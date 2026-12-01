/**
 * @license
 * Copyright 2026 Qwen Team
 * SPDX-License-Identifier: Apache-2.0
 */

/**
 * ACCEPTANCE PRC-08.1: process exit and output EOF are separate milestones.
 *
 * A nonzero exit latches the failed terminal at once, so the broker reaches
 * cleanup and release while the worker may still be delivering the stdout
 * producer end. The release must never cut that end: every case here requires
 * output completion at the exact final offset after a nonzero exit.
 *
 * - A short-lived child exits nonzero right after writing; the case loops so a
 *   release that races the EOF is caught.
 * - A descendant holds stdout open briefly after the root exits nonzero; the
 *   EOF then always follows the exit, so the case is deterministic.
 */

import { afterEach, describe, expect, it } from 'vitest';

import {
  BrokerPool,
  finished,
  nodeSpec,
  readAll,
  run,
  selectorOf,
  streamOf,
  waitFor,
} from './fixtures/byt/harness.js';
import { workerFixturePath } from '../../src/test-support/native-fixtures.js';
import type { CapBroker } from './fixtures/cap/harness.js';
import type { IoSpec } from '../../src/io/types.js';

const pool = new BrokerPool();

afterEach(async () => {
  await pool.closeAll();
});

/** Runs one spec to `finished` and checks the exact stdout end. */
async function expectCompleteStdout(
  b: CapBroker,
  spec: IoSpec,
  expected: string,
  exitCode: number,
): Promise<void> {
  const started = await run(b, spec);
  const operation = started.operation.operationId;
  const done = await waitFor(
    b,
    operation,
    finished,
    'output completion',
    15_000,
  );
  expect(done.terminal).toBe('failed');
  expect(done.terminalCause).toMatchObject({ kind: 'exited', exitCode });
  const stdout = streamOf(done, 'process-stdout');
  expect(stdout?.outputComplete).toBe(true);
  expect(stdout?.finalOffset).toBe(Buffer.byteLength(expected));
  const read = await readAll(b, selectorOf(operation, stdout));
  expect(read.bytes.toString('utf8')).toBe(expected);
}

describe('PRC-08.1 a nonzero exit never cuts the stdout producer end', () => {
  it('completes stdout for every short-lived nonzero exit', async () => {
    for (let round = 0; round < 30; round += 1) {
      const b = await pool.start();
      await expectCompleteStdout(
        b,
        {
          kind: 'spawn',
          program: workerFixturePath(),
          mode: 'bytes',
          args: ['emit', '--bytes', '38', '--exit', '197'],
          output: { capture: 'artifact' },
        },
        'x'.repeat(38),
        197,
      );
      await pool.closeAll();
    }
  }, 300_000);

  it('waits for a descendant that holds stdout after the root exits nonzero', async () => {
    const b = await pool.start();
    await expectCompleteStdout(
      b,
      nodeSpec(
        [
          "const {spawn}=require('child_process');",
          // Detached, so Node's own kill-on-close job does not end the
          // descendant with the root; it stays inside the operation's scope.
          "spawn(process.execPath,['-e',\"setTimeout(()=>require('fs').writeSync(1,'tail'),300)\"],{stdio:['ignore','inherit','ignore'],windowsHide:true,detached:true}).unref();",
          "process.stdout.write('head',()=>process.exit(3));",
        ].join(''),
        { output: { capture: 'artifact' } },
      ),
      'headtail',
      3,
    );
  }, 120_000);
});
