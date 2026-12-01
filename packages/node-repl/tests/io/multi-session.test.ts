/**
 * @license
 * Copyright 2025 Qwen
 * SPDX-License-Identifier: Apache-2.0
 */

import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { Client } from '@modelcontextprotocol/sdk/client/index.js';
import { InMemoryTransport } from '@modelcontextprotocol/sdk/inMemory.js';
import { McpServer } from '@modelcontextprotocol/sdk/server/mcp.js';
import { afterEach, describe, expect, it } from 'vitest';

import type {
  AdmissionCandidate,
  AdmissionDecision,
  AdmissionEvent,
  AdmissionRecord,
  AdmissionService,
  AdmissionSnapshot,
  RecordExpectation,
  TransitionDecision,
} from '../../src/io/admission-types.js';
import { DurableAdmissionService } from '../../src/io/admission.js';
import { createDefaultLimits } from '../../src/io/limits.js';
import type {
  JsResult,
  LimitSet,
  OperationError,
  SessionDescriptor,
} from '../../src/io/types.js';
import type { NodeReplExecOutcome } from '../../src/kernel-manager.js';
import { NodeReplSecurityPolicy } from '../../src/security-policy.js';
import { registerSessionTools } from '../../src/sessions/tools.js';
import type {
  KernelControl,
  SessionResult,
} from '../../src/sessions/registry.js';
import {
  SessionRegistry,
  parseSessionHandle,
  sessionHandle,
} from '../../src/sessions/registry.js';
import type { KernelControlResult } from '../../src/sessions/kernel-adapter.js';

const temporaryDirectories: string[] = [];

function makeRoot(): string {
  const root = fs.mkdtempSync(path.join(os.tmpdir(), 'node-repl-io-sessions-'));
  temporaryDirectories.push(root);
  return root;
}

afterEach(() => {
  while (temporaryDirectories.length > 0) {
    const directory = temporaryDirectories.pop();
    if (directory !== undefined) {
      try {
        fs.rmSync(directory, {
          recursive: true,
          force: true,
          maxRetries: 5,
          retryDelay: 100,
        });
      } catch {
        // A killed kernel may still hold its temp directory on Windows.
      }
    }
  }
});

function rejection(
  code: OperationError['code'],
  message?: string,
): OperationError {
  return {
    code,
    phase: 'admission',
    message: message ?? code,
    retryable: false,
  };
}

/**
 * Test-only implementation of the frozen admission interface. It keeps the
 * semantics the registry relies on (one durable commit per request, a
 * single-use start token, terminal before resolve) without a journal, so the
 * fenced session paths can be exercised quickly. The durable service is used in
 * its own test below.
 */
class DevelopmentAdmission implements AdmissionService {
  readonly installationId = 'development-installation';
  private readonly records = new Map<string, AdmissionRecord>();
  private readonly tokens = new Map<string, string>();
  private clock = 1_000;

  retryTimestamp(): number {
    this.clock += 1;
    return this.clock;
  }

  async admitOrResolve(
    candidate: AdmissionCandidate,
  ): Promise<AdmissionDecision> {
    const existing = this.records.get(candidate.requestId);
    if (existing !== undefined) {
      if (existing.canonicalHash !== candidate.canonicalHash) {
        return {
          kind: 'rejected',
          error: rejection('REQUEST_CONFLICT', 'canonical parameters differ'),
        };
      }
      return { kind: 'retained', record: existing };
    }
    const record: AdmissionRecord = {
      ...candidate,
      version: 1,
      phase: 'admitted',
      requestIdTimestamp: this.retryTimestamp(),
      admittedAt: this.clock,
      lifecycleResolvedAt: null,
      reservationsReleased: false,
    };
    this.records.set(candidate.requestId, record);
    const startToken = `token:${candidate.requestId}`;
    this.tokens.set(startToken, candidate.requestId);
    return { kind: 'committed', record, startToken };
  }

  async lookup(requestId: string): Promise<AdmissionRecord | null> {
    return this.records.get(requestId) ?? null;
  }

  async transition(
    expected: RecordExpectation,
    event: AdmissionEvent,
  ): Promise<TransitionDecision> {
    const record = this.records.get(expected.requestId);
    if (record === undefined || record.version !== expected.version) {
      return {
        kind: 'rejected',
        error: rejection('REQUEST_CONFLICT', 'record version moved'),
      };
    }
    if (event.kind === 'dispatch') {
      if (this.tokens.get(event.startToken) !== expected.requestId) {
        return {
          kind: 'rejected',
          error: rejection('ARGUMENT_INVALID', 'start token is not usable'),
        };
      }
      this.tokens.delete(event.startToken);
      const next: AdmissionRecord = {
        ...record,
        phase: 'started',
        version: record.version + 1,
      };
      this.records.set(expected.requestId, next);
      return { kind: 'committed', record: next };
    }
    if (event.kind === 'terminal' || event.kind === 'lost') {
      // Mirrors the durable service: queued work that never dispatched is
      // settled from 'admitted', and only 'resolve' requires a terminal record.
      if (record.phase !== 'admitted' && record.phase !== 'started') {
        return {
          kind: 'rejected',
          error: rejection('REQUEST_CONFLICT', 'not admitted or started'),
        };
      }
      const next: AdmissionRecord = {
        ...record,
        phase: event.kind === 'terminal' ? 'terminal' : 'lost',
        lifecycleResolvedAt: this.retryTimestamp(),
        version: record.version + 1,
      };
      this.records.set(expected.requestId, next);
      return { kind: 'committed', record: next };
    }
    if (record.phase !== 'terminal' && record.phase !== 'lost') {
      return {
        kind: 'rejected',
        error: rejection('REQUEST_CONFLICT', 'resolve before terminal'),
      };
    }
    const next: AdmissionRecord = {
      ...record,
      reservationsReleased: true,
      version: record.version + 1,
    };
    this.records.set(expected.requestId, next);
    return { kind: 'committed', record: next };
  }

  async recover(): Promise<AdmissionSnapshot> {
    return {
      retryTimestamp: this.clock,
      records: [...this.records.values()],
      reservations: {},
    };
  }

  async expire(): Promise<number> {
    return 0;
  }

  async close(): Promise<void> {
    return undefined;
  }
}

function outcome(
  status: NodeReplExecOutcome['status'],
  text = '',
): NodeReplExecOutcome {
  return {
    status,
    events: text.length === 0 ? [] : [{ type: 'text', kind: 'write', text }],
    rawTextTruncated: false,
    imagesDropped: 0,
    ...(status === 'ok'
      ? {}
      : { error: { name: 'Error', message: `development ${status}` } }),
    stats: {
      durationMs: 1,
      generation: 1,
      pid: null,
      droppedStaleFrames: 0,
      kernelReplaced: false,
      rawTextBytes: text.length,
      stderrBytes: 0,
      imageCount: 0,
    },
  };
}

interface PendingExecution {
  resolve(value: NodeReplExecOutcome): void;
  reject(error: Error): void;
}

/** Deterministic adapter: each start waits until the test settles it. */
class FakeKernel implements KernelControl {
  generation = 1;
  readonly pending: PendingExecution[] = [];
  starts = 0;
  resets = 0;
  closes = 0;
  complete = true;
  ignoreAbort = false;
  readonly registeredRoots: string[] = [];
  readonly manager = {
    getKernelPid: () => null,
    addModuleRoot: async (root: string) => {
      this.registeredRoots.push(root);
      return { path: root, added: true };
    },
  };

  start(request: { code: string; timeoutMs: number; signal?: AbortSignal }) {
    this.starts += 1;
    const execution = {
      resolve: undefined as unknown as (value: NodeReplExecOutcome) => void,
      reject: undefined as unknown as (error: Error) => void,
    };
    const completion = new Promise<NodeReplExecOutcome>((resolve, reject) => {
      execution.resolve = resolve;
      execution.reject = reject;
      const onAbort = () => {
        if (!this.ignoreAbort) {
          resolve(outcome('cancelled'));
        }
      };
      request.signal?.addEventListener('abort', onAbort, { once: true });
    });
    this.pending.push(execution);
    return { completion, cancel: () => undefined };
  }

  settle(index: number, result: NodeReplExecOutcome): void {
    const execution = this.pending[index];
    if (execution === undefined) {
      throw new Error(`no pending execution at ${index}`);
    }
    execution.resolve(result);
  }

  getGeneration(): number {
    return this.generation;
  }

  getCleanupState() {
    return {
      complete: this.complete,
      certainty: this.complete ? ('proved' as const) : ('uncertain' as const),
      pendingProcessIds: [],
    };
  }

  reconcileCleanup() {
    return this.getCleanupState();
  }

  async reset(): Promise<KernelControlResult> {
    this.resets += 1;
    this.generation += 1;
    return { generation: this.generation, cleanup: this.getCleanupState() };
  }

  async close(): Promise<KernelControlResult> {
    this.closes += 1;
    return { generation: this.generation, cleanup: this.getCleanupState() };
  }
}

function runtimeContext(
  root: string,
  overrides: { now?: () => number; idleExpiryMs?: number } = {},
) {
  return {
    homeDir: os.homedir(),
    tmpRootDir: path.join(root, 'repl-tmp'),
    policy: NodeReplSecurityPolicy.default(),
    readableRoots: [root],
    envBaseline: { PATH: process.env['PATH'] ?? '' },
    ...overrides,
  };
}

async function waitFor(
  predicate: () => boolean | Promise<boolean>,
): Promise<void> {
  for (let attempt = 0; attempt < 200; attempt += 1) {
    if (await predicate()) {
      return;
    }
    await new Promise((resolve) => setTimeout(resolve, 10));
  }
  throw new Error('waitFor deadline');
}

async function waitForPhase(
  registry: SessionRegistry,
  handle: string,
  requestId: string,
  phase: 'queued' | 'running' | 'terminal',
): Promise<boolean> {
  for (let attempt = 0; attempt < 200; attempt += 1) {
    const status = await registry.status(handle, requestId);
    if (status.ok && status.result.phase === phase) {
      return true;
    }
    await new Promise((resolve) => setTimeout(resolve, 25));
  }
  return false;
}

function makeRegistry(
  options: {
    admission?: AdmissionService;
    reservations?: { session?: string; evaluation?: string };
    root?: string;
    limits?: LimitSet;
    now?: () => number;
    idleExpiryMs?: number;
    createAdapter?: () => KernelControl;
    managedOperations?: { count(sessionId: string): number };
  } = {},
): { registry: SessionRegistry; root: string; admission: AdmissionService } {
  const root = options.root ?? makeRoot();
  const admission = options.admission ?? new DevelopmentAdmission();
  const registry = new SessionRegistry({
    admission,
    hostId: 'development-host',
    brokerInstance: 'development-broker',
    limits: options.limits ?? createDefaultLimits(),
    ...(options.reservations === undefined
      ? {}
      : { reservations: options.reservations }),
    runtime: {
      ...runtimeContext(root, {
        ...(options.now === undefined ? {} : { now: options.now }),
        ...(options.idleExpiryMs === undefined
          ? {}
          : { idleExpiryMs: options.idleExpiryMs }),
      }),
      ...(options.createAdapter === undefined
        ? {}
        : { createAdapter: () => options.createAdapter!() }),
      ...(options.managedOperations === undefined
        ? {}
        : { managedOperations: options.managedOperations }),
    },
  });
  return { registry, root, admission };
}

function text(result: JsResult): string {
  return result.text;
}

const RID_BASE = Date.now();

function rid(sequence: number): string {
  return `r1.${RID_BASE}.${sequence.toString(16).padStart(32, '0')}`;
}

function handleOwner(
  descriptor: Pick<SessionDescriptor, 'hostId' | 'brokerInstance'>,
): { hostId: string; brokerInstance: string } {
  return {
    hostId: descriptor.hostId,
    brokerInstance: descriptor.brokerInstance,
  };
}

function handleOf(
  descriptor: Pick<
    SessionDescriptor,
    'sessionId' | 'generation' | 'hostId' | 'brokerInstance'
  >,
): string {
  return sessionHandle(
    descriptor.sessionId,
    descriptor.generation,
    handleOwner(descriptor),
  );
}

function expectOk<T>(
  result: SessionResult<T>,
  label: string,
): asserts result is { ok: true; result: T } {
  if (!result.ok) {
    throw new Error(`${label}: ${JSON.stringify(result.error)}`);
  }
}

describe('explicit sessions and isolated evaluation', () => {
  it('collects bounded diagnostic rows without expiring, touching or querying kernels', async () => {
    let now = 10_000;
    const fake = new FakeKernel();
    const { registry, root } = makeRegistry({
      now: () => now,
      idleExpiryMs: 100,
      createAdapter: () => fake,
    });
    const opened = await registry.open({ requestId: rid(161), cwd: root });
    expectOk(opened, 'open diagnostic session');
    const handle = handleOf(opened.result);
    try {
      const before = registry.describe(handle)!;
      now += 200;
      fake.manager.getKernelPid = () => {
        throw new Error('diagnostics queried the kernel');
      };
      expect(registry.diagnosticSnapshot(null, 0)).toEqual({
        total: 1,
        rows: [],
      });
      const selected = registry.diagnosticSnapshot({
        sessionId: opened.result.sessionId,
        generation: opened.result.generation,
      });
      expect(selected.rows).toEqual([
        {
          sessionId: opened.result.sessionId,
          generation: opened.result.generation,
          state: 'open',
          activeJobs: 0,
          queuedEvaluations: 0,
          expiresAt: before.expiresAt,
        },
      ]);
      expect(fake.closes).toBe(0);
      expect(fake.starts).toBe(0);
      expect(
        registry.diagnosticSnapshot({
          sessionId: opened.result.sessionId,
          generation: 2,
        }).total,
      ).toBe(0);
      selected.rows[0].state = 'closed';
      expect(registry.diagnosticSnapshot(null).rows[0].state).toBe('open');
      fake.manager.getKernelPid = () => null;
      expect(registry.describe(handle)?.lastActivityAt).toBe(
        before.lastActivityAt,
      );
      const closed = await registry.close(handle);
      expectOk(closed, 'close diagnostic session');
      expect(registry.diagnosticSnapshot(null).rows[0].state).toBe('closed');
    } finally {
      fake.manager.getKernelPid = () => null;
      await registry.dispose();
    }
  });

  it('keeps two bindings isolated and resets only its own kernel', async () => {
    const { registry, root } = makeRegistry();
    const first = await registry.open({ requestId: rid(1), cwd: root });
    const second = await registry.open({ requestId: rid(2), cwd: root });
    expectOk(first, 'open first');
    expectOk(second, 'open second');
    const firstHandle = handleOf(first.result);
    const secondHandle = handleOf(second.result);

    const write = await registry.execute(firstHandle, {
      requestId: rid(3),
      code: 'globalThis.shared = "only-a"; nodeRepl.write("a-set");',
      timeoutMs: 20_000,
    });
    expectOk(write, 'execute a-1');
    expect(write.result.text).toBe('a-set');

    const other = await registry.execute(secondHandle, {
      requestId: rid(4),
      code: 'nodeRepl.write(typeof globalThis.shared);',
      timeoutMs: 20_000,
    });
    expectOk(other, 'execute b-1');
    expect(other.result.text).toBe('undefined');

    const bSet = await registry.execute(secondHandle, {
      requestId: rid(5),
      code: 'globalThis.shared = "only-b"; nodeRepl.write("b-set");',
      timeoutMs: 20_000,
    });
    expect(bSet.ok && bSet.result.text).toBe('b-set');

    const reset = await registry.reset(firstHandle);
    expectOk(reset, 'reset first');
    expect(reset.result.session.generation).toBe(2);

    const stale = await registry.execute(firstHandle, {
      requestId: rid(6),
      code: 'nodeRepl.write("should not run")',
      timeoutMs: 30_000,
    });
    expect(stale.ok).toBe(false);
    if (stale.ok) return;
    expect(stale.error.code).toBe('SESSION_GENERATION_STALE');

    const freshHandle = handleOf(reset.result.session);
    const cleared = await registry.execute(freshHandle, {
      requestId: rid(7),
      code: 'nodeRepl.write(typeof globalThis.shared);',
      timeoutMs: 20_000,
    });
    expect(cleared.ok && cleared.result.text).toBe('undefined');

    const survivor = await registry.execute(secondHandle, {
      requestId: rid(8),
      code: 'nodeRepl.write(globalThis.shared);',
      timeoutMs: 20_000,
    });
    expect(survivor.ok && survivor.result.text).toBe('only-b');
    await registry.dispose();
  }, 120_000);

  it('withdraws queued work and reports status while the kernel is busy', async () => {
    const { registry } = makeRegistry();
    const opened = await registry.open({ requestId: rid(9), cwd: makeRoot() });
    expectOk(opened, 'open session');
    const handle = handleOf(opened.result);

    const running = registry.execute(handle, {
      requestId: rid(10),
      code: 'await new Promise((resolve) => setTimeout(resolve, 15_000)); nodeRepl.write("slow-done");',
      timeoutMs: 30_000,
    });
    const busy = await waitForPhase(registry, handle, rid(10), 'running');
    expect(busy).toBe(true);

    const queued = registry.execute(handle, {
      requestId: rid(11),
      code: 'nodeRepl.write("queued-done")',
      timeoutMs: 30_000,
    });
    const snapshot = await waitForPhase(registry, handle, rid(11), 'queued');
    expect(snapshot).toBe(true);
    const detail = await registry.status(handle, rid(11));
    expect(detail.ok && detail.result.queuePosition).toBe(1);

    const cancelled = await registry.cancel(handle, rid(11));
    expect(cancelled.ok && cancelled.result.withdrawn).toBe(true);
    expect(await queued).toMatchObject({ ok: false });

    const finished = await running;
    expect(finished.ok && text(finished.result)).toBe('slow-done');
    const terminal = await registry.status(handle, rid(11));
    expect(terminal.ok && terminal.result.phase).toBe('terminal');
    await registry.dispose();
  }, 120_000);

  it('replaces the kernel when a running evaluation does not cooperate', async () => {
    const limits = createDefaultLimits();
    limits.cancellation.gracefulMs = 200;
    const { registry, root } = makeRegistry({ limits });
    const marker = path.join(root, 'blocking-cell-started');
    const opened = await registry.open({ requestId: rid(12), cwd: root });
    expectOk(opened, 'open session');
    const handle = handleOf(opened.result);

    const blocked = registry.execute(handle, {
      requestId: rid(13),
      code: [
        "const fs = await import('node:fs');",
        `fs.writeFileSync(${JSON.stringify(marker)}, 'started');`,
        'while (true) {}',
      ].join('\n'),
      timeoutMs: 60_000,
    });
    expect(await waitForPhase(registry, handle, rid(13), 'running')).toBe(true);
    // A running record is not yet a launched kernel, and a launched kernel is
    // not yet an executing cell. The cell writes this marker as its first
    // statement and then never yields, so the marker is the real condition for
    // "the abort cannot be observed"; no fixed sleep bounds that.
    const startedBy = Date.now() + 60_000;
    while (!fs.existsSync(marker) && Date.now() < startedBy) {
      await new Promise((resolve) => setTimeout(resolve, 25));
    }
    expect(fs.existsSync(marker)).toBe(true);
    const cancelled = await registry.cancel(handle, rid(13));
    expect(cancelled.ok).toBe(true);
    if (!cancelled.ok) return;
    expect(cancelled.result.kernelReplaced).toBe(true);
    expect(cancelled.result.generation).toBe(2);

    const result = await blocked;
    expect(result.ok).toBe(false);
    if (result.ok) return;
    expect(result.error.code).toBe('SESSION_RESET');
    await registry.dispose();
  }, 120_000);

  it('enforces admitted and queued capacity from the effective limits', async () => {
    const limits = createDefaultLimits();
    limits.sessions.maxAdmitted = 1;
    limits.js.queuedPerSession = 1;
    const fake = new FakeKernel();
    const { registry } = makeRegistry({ limits, createAdapter: () => fake });
    const opened = await registry.open({ requestId: rid(14), cwd: makeRoot() });
    expectOk(opened, 'open session');
    const handle = handleOf(opened.result);

    const full = await registry.open({ requestId: rid(15), cwd: makeRoot() });
    expect(full.ok).toBe(false);
    if (!full.ok) {
      expect(full.error.code).toBe('CAPACITY_EXCEEDED');
      expect(full.error.dimension).toBe('sessions.maxAdmitted');
    } else {
      throw new Error('capacity fence accepted a second session');
    }

    const running = registry.execute(handle, {
      requestId: rid(16),
      code: '1',
      timeoutMs: 30_000,
    });
    const queued = registry.execute(handle, {
      requestId: rid(11),
      code: '2',
      timeoutMs: 30_000,
    });
    const overflow = await registry.execute(handle, {
      requestId: rid(17),
      code: '3',
      timeoutMs: 30_000,
    });
    expect(overflow.ok).toBe(false);
    if (!overflow.ok) {
      expect(overflow.error.code).toBe('CAPACITY_EXCEEDED');
      expect(overflow.error.dimension).toBe('js.queuedPerSession');
    }

    const withdrawn = await registry.cancel(handle, rid(11));
    expect(withdrawn.ok && withdrawn.result.withdrawn).toBe(true);
    const stillUsable = await registry.status(handle, rid(16));
    expect(stillUsable.ok).toBe(true);
    fake.settle(0, outcome('ok', 'ran'));
    await running;
    await queued.catch(() => undefined);
    const closed = await registry.close(handle);
    expect(closed.ok).toBe(true);
    await registry.dispose();
  });

  it('expires an idle session without recycling it', async () => {
    let now = 1_000_000;
    const limits = createDefaultLimits();
    const fake = new FakeKernel();
    const { registry } = makeRegistry({
      limits,
      now: () => now,
      idleExpiryMs: 5_000,
      createAdapter: () => fake,
    });
    const opened = await registry.open({ requestId: rid(18), cwd: makeRoot() });
    expectOk(opened, 'open session');
    const handle = handleOf(opened.result);
    now += 5_001;

    const expired = await registry.execute(handle, {
      requestId: rid(19),
      code: '1',
      timeoutMs: 30_000,
    });
    expect(expired.ok).toBe(false);
    if (!expired.ok) {
      expect(expired.error.code).toBe('SESSION_EXPIRED');
    }
    const listed = await registry.list();
    expect(listed.ok).toBe(true);
    if (listed.ok) {
      expect(listed.result.sessions[0]?.state).toBe('expired');
    }
    const resumed = await registry.resume(handle);
    expect(resumed.ok).toBe(false);
    if (!resumed.ok) {
      expect(resumed.error.code).toBe('SESSION_EXPIRED');
    }
    const closed = await registry.close(handle);
    expect(closed.ok).toBe(true);
    await registry.dispose();
  });

  it('rejects unknown handles and foreign generations deterministically', async () => {
    const fake = new FakeKernel();
    const { registry } = makeRegistry({ createAdapter: () => fake });
    const unknown = await registry.resume(
      sessionHandle('s-00000000-0000-4000-8000-000000000000', 1, {
        hostId: 'development-host',
        brokerInstance: 'development-broker',
      }),
    );
    expect(unknown.ok).toBe(false);
    if (!unknown.ok) {
      expect(unknown.error.code).toBe('SESSION_UNKNOWN');
    }
    const opened = await registry.open({ requestId: rid(20), cwd: makeRoot() });
    expectOk(opened, 'open session');
    const parsed = parseSessionHandle(handleOf(opened.result));
    expect(parsed?.generation).toBe(1);
    const stale = await registry.execute(
      sessionHandle(opened.result.sessionId, 7, handleOwner(opened.result)),
      {
        requestId: rid(21),
        code: '1',
      },
    );
    expect(stale.ok).toBe(false);
    if (!stale.ok) {
      expect(stale.error.code).toBe('SESSION_GENERATION_STALE');
    }
    const reset = await registry.reset(handleOf(opened.result));
    expect(reset.ok && reset.result.session.generation).toBe(2);
    const previous = await registry.execute(
      sessionHandle(opened.result.sessionId, 1, handleOwner(opened.result)),
      { requestId: rid(22), code: '1' },
    );
    expect(previous.ok).toBe(false);
    if (!previous.ok) {
      expect(previous.error.code).toBe('SESSION_GENERATION_STALE');
    }
    await registry.dispose();
  });

  it('records a real durable admission before dispatch', async () => {
    const root = makeRoot();
    // The durable owner publishes an async factory; the frozen interface is
    // unchanged, so the registry still consumes an injected instance.
    const admission = await DurableAdmissionService.open({
      directory: path.join(root, 'admission'),
      capacity: { 'js.admittedGlobal': 9, 'sessions.admitted': 4 },
    });
    const fake = new FakeKernel();
    const { registry } = makeRegistry({
      admission,
      root,
      reservations: {
        session: 'sessions.admitted',
        evaluation: 'js.admittedGlobal',
      },
      createAdapter: () => fake,
    });
    const opened = await registry.open({ requestId: rid(23), cwd: root });
    expectOk(opened, 'open session');
    const handle = handleOf(opened.result);
    const executing = registry.execute(handle, {
      requestId: rid(24),
      code: '1',
      timeoutMs: 30_000,
    });
    await new Promise((resolve) => setTimeout(resolve, 20));
    const admitted = await admission.lookup(rid(24));
    expect(admitted?.phase).toBe('started');
    expect(admitted?.reservationsReleased).toBe(false);
    fake.settle(0, outcome('ok', 'durable'));
    const result = await executing;
    expect(result.ok && result.result.text).toBe('durable');
    const terminal = await admission.lookup(rid(24));
    expect(terminal?.phase).toBe('terminal');
    expect(terminal?.reservationsReleased).toBe(true);
    await registry.dispose();
    await admission.close();
  });

  describe('session lifecycle corrections', () => {
    it('refuses a stale close and keeps the newer generation alive', async () => {
      const fake = new FakeKernel();
      const { registry } = makeRegistry({ createAdapter: () => fake });
      const opened = await registry.open({
        requestId: rid(40),
        cwd: makeRoot(),
      });
      expectOk(opened, 'open');
      const original = sessionHandle(
        opened.result.sessionId,
        1,
        handleOwner(opened.result),
      );
      const reset = await registry.reset(original);
      expectOk(reset, 'reset');
      const staleClose = await registry.close(original);
      expect(staleClose.ok).toBe(false);
      if (!staleClose.ok) {
        expect(staleClose.error.code).toBe('SESSION_GENERATION_STALE');
      }
      expect(registry.describe(original)?.state).toBe('open');
      await registry.dispose();
    });

    it('resolves a retained open before fresh capacity', async () => {
      const limits = createDefaultLimits();
      limits.sessions.maxAdmitted = 1;
      const fake = new FakeKernel();
      const { registry, root } = makeRegistry({
        limits,
        createAdapter: () => fake,
      });
      const opened = await registry.open({ requestId: rid(41), cwd: root });
      expectOk(opened, 'open');
      const retry = await registry.open({ requestId: rid(41), cwd: root });
      expectOk(retry, 'retained open');
      expect(retry.result.sessionId).toBe(opened.result.sessionId);
      expect(fake.closes).toBe(0);
      await registry.dispose();
    });

    it('resolves a retained open after its cwd disappears and session closes', async () => {
      const { registry, root } = makeRegistry({
        createAdapter: () => new FakeKernel(),
      });
      const cwd = path.join(root, 'original');
      fs.mkdirSync(cwd);
      const request = { requestId: rid(90), cwd };
      try {
        const opened = await registry.open(request);
        expectOk(opened, 'open');
        fs.renameSync(cwd, path.join(root, 'moved'));
        const retry = await registry.open(request);
        expectOk(retry, 'retry after cwd moved');
        expect(retry.result.sessionId).toBe(opened.result.sessionId);
        const conflict = await registry.open({ ...request, label: 'changed' });
        expect(conflict).toMatchObject({
          ok: false,
          error: { code: 'REQUEST_CONFLICT' },
        });
        expectOk(await registry.close(handleOf(opened.result)), 'close');
        const closed = await registry.open(request);
        expectOk(closed, 'retry after close');
        expect(closed.result).toMatchObject({
          sessionId: opened.result.sessionId,
          state: 'closed',
        });
      } finally {
        await registry.dispose();
      }
    });

    it('returns the same envelope for a cached retry', async () => {
      const fake = new FakeKernel();
      const { registry } = makeRegistry({ createAdapter: () => fake });
      const opened = await registry.open({
        requestId: rid(42),
        cwd: makeRoot(),
      });
      expectOk(opened, 'open');
      const handle = sessionHandle(
        opened.result.sessionId,
        1,
        handleOwner(opened.result),
      );
      const request = { requestId: rid(43), code: 'value' };
      const first = registry.execute(handle, request);
      await waitFor(() => fake.pending.length === 1);
      fake.settle(0, outcome('ok', 'value'));
      expectOk(await first, 'first execute');
      const retry = await registry.execute(handle, request);
      expectOk(retry, 'cached retry');
      expect(retry.result.text).toBe('value');
      expect(fake.starts).toBe(1);
      await registry.dispose();
    });

    it('holds session capacity until pending cleanup is observed', async () => {
      const limits = createDefaultLimits();
      limits.sessions.maxAdmitted = 1;
      const fake = new FakeKernel();
      const { registry } = makeRegistry({ limits, createAdapter: () => fake });
      const opened = await registry.open({
        requestId: rid(44),
        cwd: makeRoot(),
      });
      expectOk(opened, 'open');
      fake.complete = false;
      const closed = await registry.close(
        sessionHandle(opened.result.sessionId, 1, handleOwner(opened.result)),
      );
      expectOk(closed, 'close');
      expect(closed.result.cleanup.complete).toBe(false);
      const second = await registry.open({
        requestId: rid(45),
        cwd: makeRoot(),
      });
      expect(second.ok).toBe(false);
      if (!second.ok) {
        expect(second.error.code).toBe('CAPACITY_EXCEEDED');
      }
      fake.complete = true;
      const reconciled = await registry.reconcile();
      expect(reconciled.complete).toBe(true);
      const third = await registry.open({
        requestId: rid(46),
        cwd: makeRoot(),
      });
      expectOk(third, 'open after cleanup');
      await registry.dispose();
    });

    it('settles a withdrawn queued evaluation durably', async () => {
      const fake = new FakeKernel();
      const admission = new DevelopmentAdmission();
      const { registry } = makeRegistry({
        admission,
        createAdapter: () => fake,
      });
      const opened = await registry.open({
        requestId: rid(47),
        cwd: makeRoot(),
      });
      expectOk(opened, 'open');
      const handle = sessionHandle(
        opened.result.sessionId,
        1,
        handleOwner(opened.result),
      );
      const running = registry.execute(handle, {
        requestId: rid(48),
        code: 'a',
      });
      await waitFor(() => fake.pending.length === 1);
      const queuedId = rid(49);
      const queued = registry.execute(handle, {
        requestId: queuedId,
        code: 'b',
      });
      await waitFor(async () => {
        const status = await registry.status(handle, queuedId);
        return status.ok && status.result.phase === 'queued';
      });
      await registry.cancel(handle, queuedId);
      await queued;
      const record = await admission.lookup(queuedId);
      expect(record?.phase).toBe('lost');
      expect(record?.reservationsReleased).toBe(true);
      fake.settle(0, outcome('ok', 'a'));
      await running;
      await registry.dispose();
    });

    it('applies an updated context to the next kernel, not the live heap', async () => {
      const kernels: FakeKernel[] = [];
      const { registry, root } = makeRegistry({
        createAdapter: () => {
          const kernel = new FakeKernel();
          kernels.push(kernel);
          return kernel;
        },
      });
      const opened = await registry.open({ requestId: rid(50), cwd: root });
      expectOk(opened, 'open');
      const handle = sessionHandle(
        opened.result.sessionId,
        1,
        handleOwner(opened.result),
      );
      const executing = registry.execute(handle, {
        requestId: rid(51),
        code: 'a',
      });
      await waitFor(() => kernels[0]?.pending.length === 1);
      kernels[0]?.settle(0, outcome('ok', 'a'));
      await executing;
      const later = fs.mkdtempSync(path.join(root, 'later-'));
      const updated = await registry.update(handle, {
        cwd: later,
        envPatch: { SNAPSHOT: 'changed' },
      });
      expectOk(updated, 'update');
      const reset = await registry.reset(handle);
      expectOk(reset, 'reset');
      expect(reset.result.session.generation).toBe(2);
      const current = kernels[kernels.length - 1];
      expect(kernels.length).toBeGreaterThan(1);
      expect(current?.registeredRoots).toEqual([]);
      await registry.dispose();
    });

    it('performs one replacement for concurrent cancellations', async () => {
      const limits = createDefaultLimits();
      limits.cancellation.gracefulMs = 50;
      const fake = new FakeKernel();
      fake.ignoreAbort = true;
      const { registry } = makeRegistry({ limits, createAdapter: () => fake });
      const opened = await registry.open({
        requestId: rid(52),
        cwd: makeRoot(),
      });
      expectOk(opened, 'open');
      const handle = sessionHandle(
        opened.result.sessionId,
        1,
        handleOwner(opened.result),
      );
      const id = rid(53);
      const running = registry.execute(handle, {
        requestId: id,
        code: 'blocked',
      });
      await waitFor(() => fake.pending.length === 1);
      const first = registry.cancel(handle, id);
      const second = registry.cancel(handle, id);
      const results = await Promise.all([first, second]);
      expect(fake.resets).toBe(1);
      expect(registry.describe(handle)?.generation).toBe(2);
      for (const result of results) {
        expect(result.ok).toBe(true);
        if (result.ok) {
          expect(result.result.kernelReplaced).toBe(true);
        }
      }
      fake.settle(0, outcome('cancelled'));
      await running;
      await registry.dispose();
    });

    it('forwards configured module roots and preload before the first evaluation', async () => {
      const fake = new FakeKernel();
      const root = makeRoot();
      const registry = new SessionRegistry({
        admission: new DevelopmentAdmission(),
        hostId: 'development-host',
        brokerInstance: 'development-broker',
        limits: createDefaultLimits(),
        runtime: {
          homeDir: os.homedir(),
          tmpRootDir: path.join(root, 'repl-tmp'),
          policy: NodeReplSecurityPolicy.default(),
          readableRoots: [root],
          envBaseline: { PATH: process.env['PATH'] ?? '' },
          moduleRoots: [root],
          preloadCua: false,
          createAdapter: () => fake,
        },
      });
      const opened = await registry.open({ requestId: rid(54), cwd: root });
      expectOk(opened, 'open');
      const handle = sessionHandle(
        opened.result.sessionId,
        1,
        handleOwner(opened.result),
      );
      const executing = registry.execute(handle, {
        requestId: rid(55),
        code: 'a',
      });
      await waitFor(() => fake.pending.length === 1);
      expect(fake.registeredRoots).toEqual([root]);
      fake.settle(0, outcome('ok', 'a'));
      await executing;
      await registry.dispose();
    });

    it('keeps capacity while managed operations still own the session', async () => {
      const limits = createDefaultLimits();
      limits.sessions.maxAdmitted = 1;
      const fake = new FakeKernel();
      let managed = 1;
      const { registry } = makeRegistry({
        limits,
        createAdapter: () => fake,
        managedOperations: { count: () => managed },
      });
      const opened = await registry.open({
        requestId: rid(58),
        cwd: makeRoot(),
      });
      expectOk(opened, 'open');
      const closed = await registry.close(
        sessionHandle(opened.result.sessionId, 1, handleOwner(opened.result)),
      );
      expectOk(closed, 'close');
      expect(closed.result.cleanup.complete).toBe(false);
      expect(closed.result.cleanup.certainty).toBe('uncertain');
      const blocked = await registry.open({
        requestId: rid(59),
        cwd: makeRoot(),
      });
      expect(blocked.ok).toBe(false);
      if (!blocked.ok) {
        expect(blocked.error.code).toBe('CAPACITY_EXCEEDED');
      }
      managed = 0;
      const reconciled = await registry.reconcile();
      expect(reconciled.complete).toBe(true);
      const allowed = await registry.open({
        requestId: rid(60),
        cwd: makeRoot(),
      });
      expectOk(allowed, 'open after managed release');
      await registry.dispose();
    });

    it('keeps a failed evaluation message visible in its text', async () => {
      const fake = new FakeKernel();
      const { registry } = makeRegistry({ createAdapter: () => fake });
      const opened = await registry.open({
        requestId: rid(61),
        cwd: makeRoot(),
      });
      expectOk(opened, 'open');
      const handle = handleOf(opened.result);
      const executing = registry.execute(handle, {
        requestId: rid(62),
        code: 'throw new Error("boom")',
      });
      await waitFor(() => fake.pending.length === 1);
      fake.settle(0, {
        ...outcome('error'),
        error: { name: 'TypeError', message: 'boom', stack: 'TypeError: boom' },
      });
      const result = await executing;
      expectOk(result, 'failed evaluation');
      expect(result.result.terminal).toBe('failed');
      expect(result.result.text).toContain('[node_repl error] TypeError: boom');
      expect(result.result.text).toContain('TypeError: boom');
      await registry.dispose();
    });

    it('revokes an in-flight open instead of creating a kernel after disposal', async () => {
      const fake = new FakeKernel();
      const admission = new DevelopmentAdmission();
      let releaseAdmission!: () => void;
      const gate = new Promise<void>((resolve) => {
        releaseAdmission = resolve;
      });
      let began!: () => void;
      const claimed = new Promise<void>((resolve) => {
        began = resolve;
      });
      const originalAdmit = admission.admitOrResolve.bind(admission);
      admission.admitOrResolve = async (candidate) => {
        began();
        await gate;
        return originalAdmit(candidate);
      };
      const { registry } = makeRegistry({
        admission,
        createAdapter: () => fake,
      });
      const requestId = rid(63);
      const opening = registry.open({ requestId, cwd: makeRoot() });
      await claimed;
      const disposing = registry.dispose();
      releaseAdmission();
      const [opened] = await Promise.all([opening, disposing]);
      expect(opened.ok).toBe(false);
      if (!opened.ok) {
        expect(opened.error.code).toBe('INTERNAL');
      }
      expect(fake.starts).toBe(0);
      const listed = await registry.list({ includeClosed: true });
      expect(listed.ok).toBe(true);
      if (listed.ok) {
        expect(listed.result.sessions).toHaveLength(0);
      }
      const record = await admission.lookup(requestId);
      expect(record?.phase).toBe('lost');
      expect(record?.reservationsReleased).toBe(true);
    });
    it('routes a real MCP abort to its own request', async () => {
      const limits = createDefaultLimits();
      limits.cancellation.gracefulMs = 50;
      const fake = new FakeKernel();
      fake.ignoreAbort = true;
      const { registry } = makeRegistry({ limits, createAdapter: () => fake });
      const opened = await registry.open({
        requestId: rid(56),
        cwd: makeRoot(),
      });
      expectOk(opened, 'open');
      const handle = sessionHandle(
        opened.result.sessionId,
        1,
        handleOwner(opened.result),
      );
      const server = new McpServer({ name: 'session-test', version: '1.0.0' });
      registerSessionTools(server, {
        registry,
        // Silent test renderer: production uses the shared formatToolResult.
        render: (envelope) => ({
          content: [{ type: 'text', text: envelope.ok ? 'ok' : 'error' }],
        }),
      });
      const [clientTransport, serverTransport] =
        InMemoryTransport.createLinkedPair();
      await server.connect(serverTransport);
      const client = new Client({
        name: 'session-test-client',
        version: '1.0.0',
      });
      await client.connect(clientTransport);
      try {
        const controller = new AbortController();
        const call = client
          .callTool(
            {
              name: 'js',
              arguments: {
                session: handle,
                requestId: rid(57),
                code: 'blocked',
              },
            },
            undefined,
            { signal: controller.signal },
          )
          .catch((error: unknown) => error);
        await waitFor(() => fake.pending.length === 1);
        controller.abort();
        await waitFor(() => fake.resets === 1);
        expect(fake.resets).toBe(1);
        fake.settle(0, outcome('cancelled'));
        await call;
      } finally {
        await client.close();
        await server.close();
        await registry.dispose();
      }
    });
  });
});
