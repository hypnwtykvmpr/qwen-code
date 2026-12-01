/**
 * @license
 * Copyright 2026 Qwen Team
 * SPDX-License-Identifier: Apache-2.0
 */

/**
 * PRC-06.1 escalation evidence.
 *
 * The worker reports the native escalation behind a cancelled operation's
 * termination predicate: the graceful step it had or the honest absence of one,
 * the intake it stopped and the bytes that implies, the instant forced cleanup
 * was invoked with the scope it acted within, and when cleanup was proved.
 * `parseEscalation` is the one validation gate for that fact, so a sequence that
 * runs backwards, an unknown action or an unnamed forcing scope is refused
 * rather than projected as a fabricated order.
 *
 * The MCP-level case below proves the broker side still answers the two
 * contract questions separately (requested vs proved cleanup) within the five
 * second objective. The native instants themselves are asserted through this
 * parser because the portable broker harness settles before the worker's
 * terminal record crosses its own process boundary.
 */

import { afterEach, describe, expect, it } from 'vitest';

import { parseEscalation } from '../../src/io/native-process-backend.js';
import {
  BrokerPool,
  cancel,
  nodeSpec,
  run,
  settled,
  status,
  waitFor,
} from './fixtures/byt/harness.js';

const pool = new BrokerPool();

afterEach(async () => {
  await pool.closeAll();
});

describe('PRC-06.1 cancellation escalation', () => {
  it('requests, then proves cleanup separately, within the five second objective', async () => {
    const b = await pool.start();
    const started = await run(b, nodeSpec('setInterval(()=>{},1000)'));
    const operation = started.operation.operationId;
    await waitFor(
      b,
      operation,
      (value) => value.state === 'running',
      'running',
    );
    const begun = performance.now();
    const { result } = await cancel(b, operation);
    expect(result.requested).toBe(true);
    const done = await waitFor(b, operation, settled, 'cancelled operation');
    expect(performance.now() - begun).toBeLessThanOrEqual(5_000);
    expect(done.terminal).toBe('cancelled');
    expect(done.terminalCause?.kind).toBe('cancelled');
    expect(done.cleanupComplete).toBe(true);
    // A late escalation never rewrites the cause identity.
    const after = await status(b, operation);
    expect(after.terminalCause).toEqual(done.terminalCause);
  }, 60_000);

  it('refuses an escalation pair that runs backwards or names an unknown action', () => {
    expect(
      parseEscalation({
        gracefulAction: 'stdin-close',
        requestedAtNativeMs: 10,
        forcedAtNativeMs: 9,
      }),
    ).toBeNull();
    expect(
      parseEscalation({
        gracefulAction: 'sigterm',
        requestedAtNativeMs: 10,
        forcedAtNativeMs: 12,
      }),
    ).toBeNull();
    expect(
      parseEscalation({
        gracefulAction: 'none',
        requestedAtNativeMs: 0,
        forcedAtNativeMs: 0,
      }),
    ).toBeNull();
    expect(
      parseEscalation({
        gracefulAction: 'none',
        requestedAtNativeMs: 10,
        forcedAtNativeMs: 0,
      }),
    ).toEqual({
      gracefulAction: 'none',
      gracefulDetail: null,
      requestedAtNativeMs: 10,
      inputClosedAtNativeMs: 0,
      discardedBytes: 0,
      forcedAtNativeMs: 0,
      forcedScope: null,
      cleanupCompletedAtNativeMs: 0,
    });
    // A graceful step that does not exist has to say why.
    expect(
      parseEscalation({
        gracefulAction: 'unavailable',
        requestedAtNativeMs: 10,
        forcedAtNativeMs: 10,
      }),
    ).toBeNull();
    // A forced step has to name the scope it acted within.
    expect(
      parseEscalation({
        gracefulAction: 'none',
        requestedAtNativeMs: 10,
        forcedAtNativeMs: 12,
      }),
    ).toBeNull();
    expect(parseEscalation(undefined)).toBeNull();
    expect(parseEscalation({ gracefulAction: 'none' })).toBeNull();
  });

  it('accepts a well-formed escalation exactly', () => {
    expect(
      parseEscalation({
        gracefulAction: 'interrupt',
        gracefulDetail: null,
        requestedAtNativeMs: 1_000,
        inputClosedAtNativeMs: 1_000,
        discardedBytes: 4,
        forcedAtNativeMs: 3_000,
        forcedScope: 'job',
        cleanupCompletedAtNativeMs: 3_200,
      }),
    ).toEqual({
      gracefulAction: 'interrupt',
      gracefulDetail: null,
      requestedAtNativeMs: 1_000,
      inputClosedAtNativeMs: 1_000,
      discardedBytes: 4,
      forcedAtNativeMs: 3_000,
      forcedScope: 'job',
      cleanupCompletedAtNativeMs: 3_200,
    });
    // An unavailable step carries its reason.
    expect(
      parseEscalation({
        gracefulAction: 'unavailable',
        gracefulDetail: 'no platform graceful action for bytes mode',
        requestedAtNativeMs: 1_000,
        forcedAtNativeMs: 1_000,
        forcedScope: 'process-group',
      }),
    ).toMatchObject({
      gracefulAction: 'unavailable',
      forcedScope: 'process-group',
    });
    // A cleanup instant before the cancel is refused, not projected.
    expect(
      parseEscalation({
        gracefulAction: 'none',
        requestedAtNativeMs: 1_000,
        forcedAtNativeMs: 1_000,
        forcedScope: 'job',
        cleanupCompletedAtNativeMs: 999,
      }),
    ).toBeNull();
  });
});
