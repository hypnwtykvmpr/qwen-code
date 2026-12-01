/**
 * @license
 * Copyright 2026 Qwen Team
 * SPDX-License-Identifier: Apache-2.0
 */

/**
 * ACCEPTANCE UJG-01.1 .. UJG-07.1: Unix process groups, containment scope,
 * detached descendants and macOS scope.
 *
 * Each suite is registered only on the platform it applies to, so a host that
 * cannot run a clause contributes no test at all rather than a skip. Every case
 * asserts the observable product facts and, where a native capability is
 * absent, the declared unsupported result instead of pretending the behavior
 * was tested.
 */

import { existsSync, readFileSync, rmSync } from 'node:fs';
import { join } from 'node:path';

import { afterEach, describe, expect, it } from 'vitest';

import {
  capabilities,
  startCapBroker,
  type CapBroker,
} from './fixtures/cap/harness.js';
import type { OperationStatus } from '../../src/io/types.js';

const unix = process.platform === 'linux' || process.platform === 'darwin';
const linux = process.platform === 'linux';
const darwin = process.platform === 'darwin';
const brokers: CapBroker[] = [];

async function broker(): Promise<CapBroker> {
  const started = await startCapBroker();
  brokers.push(started);
  return started;
}

afterEach(async () => {
  for (const started of brokers.splice(0)) await started.close();
});

const shell = (script: string, extra = {}) => ({
  kind: 'shell',
  engine: 'sh',
  script,
  mode: 'script',
  ...extra,
});

async function settle(
  b: CapBroker,
  session: string,
  operation: string,
): Promise<OperationStatus> {
  // Wall-clock, not an attempt budget: a version-driven io_wait reply returns
  // at once, so a fixed count can burn out before cleanup is even due.
  const deadline = Date.now() + 110_000;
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

async function run(
  b: CapBroker,
  spec: Record<string, unknown>,
): Promise<{ status: OperationStatus; stdout: string }> {
  const session = await b.session();
  const executed = await b.ok<{ operation: { operationId: string } }>(
    'io_run',
    {
      session,
      requestId: b.requestId(),
      spec,
      waitMs: 500,
    },
  );
  const status = await settle(b, session, executed.operation.operationId);
  const stdoutStream = status.streams.find(
    (stream) => stream.stream.kind === 'process-stdout',
  )?.stream;
  const stdout =
    stdoutStream === undefined
      ? ''
      : (
          await b.ok<{ data: string }>('io_read', {
            session,
            selector: {
              operation: executed.operation.operationId,
              streamNumber: stdoutStream.streamNumber,
              direction: 'out',
            },
            cursor: 0,
            maxBytes: 65_536,
            decoder: 'utf-8',
          })
        ).data;
  return { status, stdout };
}

async function features(
  b: CapBroker,
): Promise<Record<string, { supported: boolean; detail?: string }>> {
  const state = await capabilities(b);
  return state.capabilities.features as Record<
    string,
    { supported: boolean; detail?: string }
  >;
}

describe('UJG Unix host applicability', () => {
  it('registers each containment suite only on the platform it applies to', () => {
    if (unix) {
      // The containment suites need real Unix process primitives.
      expect(typeof process.getuid).toBe('function');
      expect(typeof process.getuid?.()).toBe('number');
    } else {
      expect(process.platform).toBe('win32');
      expect(process.getuid).toBeUndefined();
    }
  });
});

if (unix) {
  describe('UJG-01.1 process group and controlling terminal before exec', () => {
    it('places every managed process in its own process group before exec', async () => {
      const b = await broker();
      const outcome = await run(
        b,
        shell(
          [
            'echo "pid=$$"',
            'echo "pgid=$(ps -o pgid= -p $$ | tr -d " ")"',
            // macOS ps has no `sid` keyword and Linux accepts `sess` as the same
            // field, so try the portable spelling first and fall back.
            'SID_VALUE=$(ps -o sess= -p $$ 2>/dev/null | tr -d " ")',
            '[ -z "$SID_VALUE" ] && SID_VALUE=$(ps -o sid= -p $$ 2>/dev/null | tr -d " ")',
            'echo "sid=$SID_VALUE"',
          ].join('\n'),
        ),
      );
      const values = new Map(
        outcome.stdout
          .trim()
          .split('\n')
          .map((line) => line.split('=') as [string, string]),
      );
      const pid = Number(values.get('pid'));
      const pgid = Number(values.get('pgid'));
      const sid = Number(values.get('sid'));
      expect(Number.isSafeInteger(pid)).toBe(true);
      expect(pgid).toBe(pid);
      expect(pgid).not.toBe(process.pid);
      expect(Number.isSafeInteger(sid)).toBe(true);
      expect(outcome.status.cleanupScope).toBe('process-group');
      expect(outcome.status.cleanupCertainty).toBe('proved');
      expect(outcome.status.cleanupComplete).toBe(true);
      // The controlling-PTY half belongs to the terminal adapter; the receipt
      // records that native gap.
      const state = await features(b);
      expect(state['io.cleanup.process-group']?.supported).toBe(true);
    }, 120_000);
  });

  describe('UJG-02.1 interactive shell job control is scoped honestly', () => {
    it('reports the terminal capability honestly instead of claiming job control', async () => {
      const b = await broker();
      const session = await b.session();
      const state = await features(b);
      const terminal = state['io.terminal'];
      const requested = await b.call<unknown>('io_run', {
        session,
        requestId: b.requestId(),
        spec: {
          kind: 'shell',
          engine: 'sh',
          script: 'exit 0',
          mode: 'terminal',
          interactive: true,
        },
      });
      if (terminal?.supported !== true) {
        expect(requested.ok).toBe(false);
        if (!requested.ok) {
          expect(requested.error.code).toBe('CAPABILITY_UNAVAILABLE');
          expect(requested.error.capability).toBe('io.terminal');
        }
        // Without a PTY shell the job-control fixtures (fg, bg, stopped job,
        // sentinel liveness) cannot be built; the receipt records that native
        // gap rather than presenting a skip as execution.
        return;
      }
      expect(requested.ok).toBe(true);
    }, 120_000);
  });

  describe('UJG-03.1 detached descendants and identity reuse', () => {
    // The status must be read while the descendant still lives: settle() waits
    // for cleanupComplete, which only becomes true after the descendant dies, so
    // a settled read can never see the escape.
    it('never claims a detached descendant was cleaned', async () => {
      const b = await broker();
      const session = await b.session();
      const pidFile = join(b.root, 'ujg-descendant.pid');
      rmSync(pidFile, { force: true });
      // macOS has no setsid binary, but its perl carries POSIX::setsid, so the
      // clause is exercised with a real setsid(2) on every Unix host. The
      // descendant records its own pid, then lives long enough for a live read.
      const script =
        `perl -MPOSIX -e 'POSIX::setsid(); ` +
        `open(my $f, ">", $ARGV[0]) or die; print $f $$; close $f; ` +
        `exec("sleep","8")' "${pidFile}" ` +
        '>/dev/null 2>&1 & echo started; exit 0';
      const executed = await b.ok<{ operation: { operationId: string } }>(
        'io_run',
        { session, requestId: b.requestId(), spec: shell(script), waitMs: 500 },
      );
      const operation = executed.operation.operationId;
      const status = () =>
        b.ok<OperationStatus>('io_status', { session, operation });
      const childPid = () => {
        try {
          const value = Number(readFileSync(pidFile, 'utf8').trim());
          return Number.isSafeInteger(value) ? value : null;
        } catch {
          return null;
        }
      };
      const childAlive = (pid: number | null) => {
        if (pid === null) return null;
        try {
          process.kill(pid, 0);
          return true;
        } catch {
          return false;
        }
      };
      const seen = (state: OperationStatus) => {
        const pid = childPid();
        return {
          pidFile: pid !== null,
          childPid: pid,
          childAlive: childAlive(pid),
          terminal: state.terminal,
          cleanupComplete: state.cleanupComplete,
          cleanupCertainty: state.cleanupCertainty,
          descendants: state.descendants ?? null,
        };
      };
      // The clause's last sentence: an emptied process group is presented as
      // process-group, never as a session or a Job. `CleanupScope` has no
      // session member, so every scope-valued field must read exactly this,
      // both while the descendant lives and after the operation settles.
      const expectProcessGroupScope = (
        state: OperationStatus,
        label: string,
      ) => {
        expect(state.cleanupScope, label).toBe('process-group');
        expect(state.resolved.cleanupScope, label).toBe('process-group');
        for (const [key, value] of Object.entries(state)) {
          if (/scope/i.test(key))
            expect(value, `${label} ${key}`).toBe('process-group');
        }
        for (const [key, value] of Object.entries(state.resolved)) {
          if (/scope/i.test(key))
            expect(value, `${label} resolved.${key}`).toBe('process-group');
        }
      };
      // The descendant's own pid file is the one readiness signal that does not
      // depend on the operation finishing: `terminal` stays null while an owned
      // descendant lives, because a zero exit is not a terminal cause until the
      // owned scope is settled. Both waits are bounded and a failure reports the
      // last state it saw instead of hanging.
      const liveBound = Date.now() + 10_000;
      let live = await status();
      while (Date.now() < liveBound) {
        if (
          existsSync(pidFile) &&
          (live.descendants?.detachedUncertain ?? 0) > 0
        )
          break;
        await new Promise((resolve) => setTimeout(resolve, 50));
        live = await status();
      }
      const liveSeen = seen(live);
      const liveState = JSON.stringify(liveSeen);
      expect(liveSeen.pidFile, liveState).toBe(true);
      expect(liveSeen.childPid, liveState).not.toBeNull();
      expect(liveSeen.childAlive, liveState).toBe(true);
      // The clause: not claimed clean while the descendant lives, and the
      // descendant is reported outside the process-group guarantee.
      expect(liveSeen.terminal, liveState).toBeNull();
      expect(
        liveSeen.cleanupComplete === true &&
          liveSeen.cleanupCertainty === 'proved',
        liveState,
      ).toBe(false);
      expect(
        liveSeen.descendants?.detachedUncertain ?? 0,
        liveState,
      ).toBeGreaterThan(0);
      expectProcessGroupScope(live, liveState);
      // Once the descendant exits, the census drops to zero and the operation
      // settles proved: the broker keeps refreshing the census while the owned
      // scope is non-empty, so the zero is observed even after the cleanup
      // objective expired.
      const settleBound = Date.now() + 40_000;
      let settled = live;
      while (Date.now() < settleBound) {
        if (settled.terminal !== null && settled.cleanupComplete) break;
        await new Promise((resolve) => setTimeout(resolve, 100));
        settled = await status();
      }
      const settledSeen = seen(settled);
      const settledState = JSON.stringify(settledSeen);
      expect(settledSeen.terminal, settledState).not.toBeNull();
      expect(settledSeen.cleanupComplete, settledState).toBe(true);
      expect(settledSeen.cleanupCertainty, settledState).toBe('proved');
      expect(
        settledSeen.descendants?.detachedUncertain ?? 0,
        settledState,
      ).toBe(0);
      expectProcessGroupScope(settled, settledState);
      rmSync(pidFile, { force: true });
      const plain = await run(b, shell('exit 0'));
      expect(plain.status.cleanupComplete).toBe(true);
      expect(plain.status.cleanupCertainty).toBe('proved');
    }, 120_000);
  });

  describe('UJG-06.1 supervisor lifelines and inherited writers', () => {
    it('reports proved cleanup and no stuck cleanup for a normal job', async () => {
      const b = await broker();
      const session = await b.session();
      const outcome = await run(b, shell('sleep 0.2; echo lifeline'));
      expect(outcome.status.cleanupComplete).toBe(true);
      expect(outcome.status.cleanupCertainty).toBe('proved');
      const diagnostics = await b.ok<{
        cleanup?: { stuckCleanup?: unknown[] };
        stuckCleanup?: unknown[];
      }>('io_diagnose', { session });
      const stuck =
        diagnostics.stuckCleanup ?? diagnostics.cleanup?.stuckCleanup ?? [];
      expect(stuck).toEqual([]);
      // The lifeline write ends, the per-operation supervisor and the FD audit
      // are native facts; the receipt records that gap.
    }, 120_000);
  });
}

if (linux) {
  describe('UJG-04.cgroup delegated cgroup mode or declared fallback', () => {
    it('uses cgroup scope when delegation exists and reports the fallback otherwise', async () => {
      const b = await broker();
      const state = await features(b);
      const cgroup = state['io.cleanup.cgroup'];
      if (cgroup?.supported !== true) {
        expect(cgroup?.supported).toBe(false);
        expect(typeof cgroup?.detail).toBe('string');
        const fallback = await run(b, shell('exit 0'));
        expect(fallback.status.cleanupScope).toBe('process-group');
        return;
      }
      const outcome = await run(b, shell('echo cgroup-mode'));
      expect(outcome.status.cleanupScope).toBe('cgroup');
      expect(outcome.status.cleanupCertainty).toBe('proved');
    }, 120_000);
  });

  describe('UJG-04.none process-group fallback without delegation', () => {
    it('runs process-group mode and reports the weaker scope', async () => {
      const b = await broker();
      const state = await features(b);
      expect(state['io.cleanup.process-group']?.supported).toBe(true);
      const outcome = await run(b, shell('echo fallback-mode'));
      if (state['io.cleanup.cgroup']?.supported === true) {
        expect(outcome.status.cleanupScope).toBe('cgroup');
        return;
      }
      expect(outcome.status.cleanupScope).toBe('process-group');
      expect(outcome.status.cleanupCertainty).toBe('proved');
    }, 120_000);
  });

  describe('UJG-05.1 cgroup termination and emptiness reconciliation', () => {
    it('reports the declared unsupported cgroup result or reconciles emptiness', async () => {
      const b = await broker();
      const state = await features(b);
      if (state['io.cleanup.cgroup']?.supported !== true) {
        expect(state['io.cleanup.cgroup']?.supported).toBe(false);
        expect(typeof state['io.cleanup.cgroup']?.detail).toBe('string');
        return;
      }
      const outcome = await run(
        b,
        shell('sh -c "sleep 1" & sleep 0.2; echo forked'),
      );
      expect(outcome.stdout).toContain('forked');
      expect(outcome.status.cleanupScope).toBe('cgroup');
      expect(outcome.status.cleanupComplete).toBe(true);
      expect(outcome.status.cleanupCertainty).toBe('proved');
    }, 120_000);
  });
}

if (darwin) {
  describe('UJG-07.1 macOS scope without Job-equivalent claims', () => {
    it('reports process-group scope and never a Job-equivalent claim', async () => {
      const b = await broker();
      const outcome = await run(b, shell('exit 0'));
      expect(outcome.status.cleanupScope).toBe('process-group');
      expect(outcome.status.cleanupScope).not.toBe('job');
      const state = await features(b);
      expect(state['io.cleanup.process-group']?.supported).toBe(true);
      const detail = String(state['io.cleanup.process-group']?.detail ?? '');
      expect(detail.toLowerCase()).not.toContain('job object');
      // The WMI/CIM forbidden-API gate is a repository script, not an MCP
      // observation; the receipt cites it as the required scan.
    }, 120_000);
  });
}
