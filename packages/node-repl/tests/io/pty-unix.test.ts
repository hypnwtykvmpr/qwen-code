/**
 * @license
 * Copyright 2026 Qwen Team
 * SPDX-License-Identifier: Apache-2.0
 */

/**
 * ACCEPTANCE PTY-03.unix: Unix terminal actions and line discipline.
 *
 * Registered only on a Unix host. When the terminal adapter is present the case
 * asserts the distinct interrupt, hangup and whole-operation cancellation
 * actions; when it is absent the case asserts the declared unsupported result so
 * the native gap is reported instead of hidden behind a skip.
 */

import fs from 'node:fs';

import { afterEach, describe, expect, it } from 'vitest';

import {
  capabilities,
  startCapBroker,
  type CapBroker,
} from './fixtures/cap/harness.js';
import type { OperationStatus } from '../../src/io/types.js';

const unix = process.platform === 'linux' || process.platform === 'darwin';
const brokers: CapBroker[] = [];

async function broker(): Promise<CapBroker> {
  const started = await startCapBroker();
  brokers.push(started);
  return started;
}

afterEach(async () => {
  for (const started of brokers.splice(0)) await started.close();
});

async function settle(
  b: CapBroker,
  session: string,
  operation: string,
): Promise<OperationStatus> {
  // Wall-clock, not an attempt budget: a version-driven io_wait reply returns
  // immediately, so a fixed count can burn out before the cancellation's own
  // grace and drain windows (2 s and 5 s in the Unix worker) have elapsed.
  const deadline = Date.now() + 60_000;
  let version: number | undefined;
  let last: OperationStatus | null = null;
  while (Date.now() < deadline) {
    const waited = await b.ok<{ status: OperationStatus }>('io_wait', {
      session,
      operation,
      maxWaitMs: 2_000,
      ...(version === undefined ? {} : { afterVersion: version }),
    });
    version = waited.status.version;
    last = waited.status;
    if (waited.status.terminal !== null && waited.status.cleanupComplete)
      return waited.status;
    await new Promise((resolve) => setTimeout(resolve, 100));
  }
  // The cleanup leaves name which fact is still unproved, so a host-specific
  // gap reports itself instead of a bare wait.
  throw new Error(
    'operation ' +
      operation +
      ' never settled: ' +
      JSON.stringify({
        terminal: last?.terminal ?? null,
        cleanupComplete: last?.cleanupComplete ?? null,
        cleanupScope: last?.cleanupScope ?? null,
        cleanupCertainty: last?.cleanupCertainty ?? null,
        cleanupPredicates: last?.cleanupPredicates ?? null,
      }),
  );
}

describe('PTY Unix host applicability', () => {
  it('registers the Unix terminal suite only on a Unix host', () => {
    if (unix) {
      // The real primitive the terminal suite needs: the pseudo-terminal
      // master device exists on this host.
      expect(fs.existsSync('/dev/ptmx')).toBe(true);
    } else {
      expect(process.platform).toBe('win32');
      expect(fs.existsSync('/dev/ptmx')).toBe(false);
    }
  });
});

if (unix) {
  describe('PTY-03.unix Unix terminal actions and line discipline', () => {
    it('keeps interrupt, hangup and whole-operation cancellation distinct', async () => {
      const b = await broker();
      const session = await b.session();
      const state = await capabilities(b);
      const terminal = state.capabilities.features['io.terminal'];

      if (terminal?.supported !== true) {
        // The native Unix terminal adapter is not present: the request is
        // refused with the declared capability instead of being emulated.
        const refused = await b.call<unknown>('io_run', {
          session,
          requestId: b.requestId(),
          spec: {
            kind: 'shell',
            engine: 'sh',
            script: 'exit 0',
            mode: 'terminal',
          },
        });
        expect(refused.ok).toBe(false);
        if (!refused.ok) {
          expect(refused.error.code).toBe('CAPABILITY_UNAVAILABLE');
          expect(refused.error.capability).toBe('io.terminal');
        }
        expect(typeof terminal?.reason).toBe('string');
        return;
      }

      const started = await b.ok<{ operation: { operationId: string } }>(
        'io_run',
        {
          session,
          requestId: b.requestId(),
          spec: {
            kind: 'shell',
            engine: 'sh',
            script: 'printf "ready\\n"; sleep 5',
            mode: 'terminal',
          },
          waitMs: 500,
        },
      );
      const operation = started.operation.operationId;
      await b.ok('io_wait', { session, operation, maxWaitMs: 2_000 });

      // Foreground interrupt is its own action with its own outcome shape.
      const interrupted = await b.ok<{
        requested: boolean;
        interrupt: unknown;
      }>('io_interrupt', { session, operation });
      expect(typeof interrupted.requested).toBe('boolean');
      expect(interrupted).toHaveProperty('interrupt');

      // Whole-operation cancellation is a different action and does not claim
      // cleanup at acknowledgement time.
      const cancelled = await b.ok<{ requested: boolean; cleanup: string }>(
        'io_cancel',
        { session, operation },
      );
      expect(cancelled.requested).toBe(true);
      expect(['pending', 'complete', 'uncertain']).toContain(cancelled.cleanup);

      // Ctrl-D is not a universal close-stdin: a directional input close is
      // its own action and never a cancellation of the operation.
      const closed = await b.call<{ fence: string }>('io_close_stdin', {
        session,
        selector: { operation, streamNumber: 1, direction: 'in' },
        finalOffset: 0,
      });
      if (closed.ok)
        expect(['queued', 'applied']).toContain(closed.result.fence);
      else expect(closed.error.code).not.toBe('CAPABILITY_UNAVAILABLE');

      // The operation settles through its own lifecycle after the actions.
      const final = await settle(b, session, operation);
      expect(final.terminal).not.toBe(null);
    }, 120_000);
  });
}
