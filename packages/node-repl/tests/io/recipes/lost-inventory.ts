/**
 * @license
 * Copyright 2026 Qwen Team
 * SPDX-License-Identifier: Apache-2.0
 */

/**
 * Materialized from api.md section 9.6 (second half), Lost reset/close
 * inventory recovery.
 *
 * A lost reset reply is recovered by listing and resuming the session: resume
 * is a recovery read and returns the current descriptor. Ordinary calls
 * (`io_run`, `io_list`) remain generation-fenced and must use the refreshed
 * descriptor's handle. A lost close reply is recovered by listing closed
 * sessions and reading the retained inventory; `session_resume` is not a
 * recovery path for a closed session.
 */

import type { IoSpec, NodeReplBridge } from '../../../src/io/types.js';
import { descriptorHandle } from '../../../src/sessions/handles.js';
import type { RecipeFixtures } from './fixtures.js';
import type { RecipeToolClient } from './tools.js';

/** Fixture-only controls that withhold the reset/close replies. */
export interface RecoveryScenario {
  loseResetReply(): void;
  loseCloseReply(): void;
}

export async function lostInventoryRecipe(
  nodeRepl: NodeReplBridge,
  tools: RecipeToolClient,
  fixtures: RecipeFixtures,
  scenario: RecoveryScenario,
): Promise<void> {
  const run = await tools.io_run({
    session: fixtures.session,
    requestId: nodeRepl.io.newRequestId(),
    spec: {
      kind: 'pipeline',
      stages: [{ program: fixtures.fixture('producer'), args: [] }],
      stdin: 'closed',
      completion: 'strict',
      output: { capture: 'artifact' },
    } satisfies IoSpec,
  });
  if (!run.ok) throw run.error;

  const before = await tools.session_resume({ session: fixtures.session });
  if (!before.ok) throw before.error;
  const generationBefore = before.result.generation;
  const initialHandle = before.result.handle;

  // Wrong host/broker precedes unknown, and a future generation is stale.
  const foreignHandle = descriptorHandle({
    ...before.result,
    hostId: 'foreign-host',
  });
  const unknownHandle = descriptorHandle({
    ...before.result,
    sessionId: 's-11111111-1111-7111-8111-111111111111',
  });
  const futureHandle = descriptorHandle({
    ...before.result,
    generation: generationBefore + 1,
  });
  const foreign = await tools.session_resume({ session: foreignHandle });
  if (foreign.ok || foreign.error.code !== 'SESSION_WRONG_BROKER') {
    throw new Error('a foreign-host handle lost its wrong-broker precedence');
  }
  const unknown = await tools.io_list({ session: unknownHandle });
  if (unknown.ok || unknown.error.code !== 'SESSION_UNKNOWN') {
    throw new Error('an unknown session id lost its unknown precedence');
  }
  const future = await tools.io_list({ session: futureHandle });
  if (future.ok || future.error.code !== 'SESSION_GENERATION_STALE') {
    throw new Error('a future generation was accepted by ordinary inventory');
  }

  scenario.loseResetReply();
  const resumed = await tools.session_resume({ session: initialHandle });
  if (!resumed.ok) throw resumed.error;
  if (resumed.result.state !== 'open') {
    throw new Error('resume after a lost reset did not return an open session');
  }
  if (resumed.result.generation <= generationBefore) {
    throw new Error('resume did not report the current generation after reset');
  }
  if (resumed.result.expiresAt === null) {
    throw new Error('an open session must keep an expiry');
  }
  const currentHandle = resumed.result.handle;

  // The pre-reset handle is stale for ordinary calls; only resume is a recovery
  // read. This is the reproduction the old fixture missed.
  const staleInventory = await tools.io_list({ session: initialHandle });
  if (
    staleInventory.ok ||
    staleInventory.error.code !== 'SESSION_GENERATION_STALE'
  ) {
    throw new Error('ordinary inventory accepted a stale pre-reset handle');
  }
  const staleRun = await tools.io_run({
    session: initialHandle,
    requestId: nodeRepl.io.newRequestId(),
    spec: {
      kind: 'pipeline',
      stages: [{ program: fixtures.fixture('producer'), args: [] }],
      stdin: 'closed',
      completion: 'strict',
    } satisfies IoSpec,
  });
  if (staleRun.ok || staleRun.error.code !== 'SESSION_GENERATION_STALE') {
    throw new Error('ordinary execution accepted a stale pre-reset handle');
  }

  const listed = await tools.session_list({ includeClosed: true });
  if (!listed.ok) throw listed.error;
  if (
    !listed.result.sessions.some(
      (session) => session.sessionId === resumed.result.sessionId,
    )
  ) {
    throw new Error(
      'the reset session is absent from the closed-inclusive list',
    );
  }

  const inventory = await tools.io_list({ session: currentHandle });
  if (!inventory.ok) throw inventory.error;
  for (const operation of inventory.result.operations) {
    if (!operation.cleanupComplete) {
      throw new Error('inventory reported an operation with unproved cleanup');
    }
    if (operation.requestId.length === 0) {
      throw new Error('inventory lost an operation request ID');
    }
  }
  const inventoryBeforeClose = inventory.result;

  scenario.loseCloseReply();
  const closedList = await tools.session_list({ includeClosed: true });
  if (!closedList.ok) throw closedList.error;
  const closed = closedList.result.sessions.find(
    (session) => session.sessionId === resumed.result.sessionId,
  );
  if (closed === undefined || closed.state !== 'closed') {
    throw new Error('the closed session was not listed');
  }
  if (closed.expiresAt !== null) {
    throw new Error('a closed session must not retain an expiry');
  }

  const resumeClosed = await tools.session_resume({ session: currentHandle });
  if (resumeClosed.ok || resumeClosed.error.code !== 'SESSION_CLOSED') {
    throw new Error('resume must refuse a closed session with SESSION_CLOSED');
  }

  // Retained inventory stays readable after close, but new execution does not.
  const afterClose = await tools.io_list({ session: currentHandle });
  if (!afterClose.ok) throw afterClose.error;
  if (
    afterClose.result.operations.length !==
      inventoryBeforeClose.operations.length ||
    afterClose.result.endpoints.length !== inventoryBeforeClose.endpoints.length
  ) {
    throw new Error('the retained inventory changed after close');
  }
  const closedRun = await tools.io_run({
    session: currentHandle,
    requestId: nodeRepl.io.newRequestId(),
    spec: {
      kind: 'pipeline',
      stages: [{ program: fixtures.fixture('producer'), args: [] }],
      stdin: 'closed',
      completion: 'strict',
    } satisfies IoSpec,
  });
  if (closedRun.ok || closedRun.error.code !== 'SESSION_CLOSED') {
    throw new Error('execution was accepted on a closed session');
  }
}
