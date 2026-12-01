/**
 * @license
 * SPDX-License-Identifier: Apache-2.0
 */

import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';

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
} from '../io/admission-types.js';
import { createDefaultLimits } from '../io/limits.js';
import type {
  ErrorCode,
  OperationError,
  Owner,
  ResourceUsage,
} from '../io/types.js';
import type { NodeReplExecOutcome } from '../kernel-manager.js';
import { NodeReplSecurityPolicy } from '../security-policy.js';
import { sessionHandle } from './handles.js';
import { SessionRegistry, type KernelControl } from './registry.js';
import type { SessionDiagnosticsObserver } from './scheduler.js';

function rejection(code: ErrorCode, message: string): OperationError {
  return { code, phase: 'admission', message, retryable: false };
}

class TestAdmission implements AdmissionService {
  readonly installationId = 'test-installation';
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

function outcome(status: NodeReplExecOutcome['status']): NodeReplExecOutcome {
  return {
    status,
    events: [],
    rawTextTruncated: false,
    imagesDropped: 0,
    ...(status === 'ok'
      ? {}
      : { error: { name: 'Error', message: 'development error' } }),
    stats: {
      durationMs: 1,
      generation: 1,
      pid: null,
      droppedStaleFrames: 0,
      kernelReplaced: false,
      rawTextBytes: 0,
      stderrBytes: 0,
      imageCount: 0,
    },
  };
}

interface PendingExecution {
  resolve(value: NodeReplExecOutcome): void;
  reject(error: Error): void;
}

class TestKernel implements KernelControl {
  readonly pending: PendingExecution[] = [];
  generation = 1;
  observation: ResourceUsage | null = null;
  usageReads = 0;
  usageThrows = false;
  beforeReset?: () => Promise<void>;
  cleanupState: {
    complete: boolean;
    certainty: 'proved' | 'uncertain';
    pendingProcessIds: number[];
  } = { complete: true, certainty: 'proved', pendingProcessIds: [] };
  readonly manager = {
    getKernelPid: () => null,
    addModuleRoot: async (root: string) => ({ path: root, added: false }),
  };

  start(_request: { code: string; timeoutMs: number; signal?: AbortSignal }) {
    const execution = {
      resolve: undefined as unknown as (value: NodeReplExecOutcome) => void,
      reject: undefined as unknown as (error: Error) => void,
    };
    const completion = new Promise<NodeReplExecOutcome>((resolve, reject) => {
      execution.resolve = resolve;
      execution.reject = reject;
    });
    this.pending.push(execution);
    return { completion, cancel: () => undefined };
  }

  getGeneration(): number {
    return this.generation;
  }

  usage(): ResourceUsage | null {
    this.usageReads++;
    if (this.usageThrows) throw new Error('observation unavailable');
    return this.observation;
  }

  getCleanupState() {
    return { ...this.cleanupState };
  }

  reconcileCleanup() {
    return this.getCleanupState();
  }

  async reset() {
    await this.beforeReset?.();
    this.observation = null;
    return { generation: this.generation, cleanup: this.getCleanupState() };
  }

  async close() {
    this.observation = null;
    return { generation: this.generation, cleanup: this.getCleanupState() };
  }

  settleWith(status: NodeReplExecOutcome['status']): void {
    const execution = this.pending.shift();
    execution?.resolve(outcome(status));
  }
}

const roots: string[] = [];

function makeRoot(): string {
  const root = fs.mkdtempSync(path.join(os.tmpdir(), 'registry-diagnostics-'));
  roots.push(root);
  return root;
}

afterEach(() => {
  for (const root of roots.splice(0)) {
    fs.rmSync(root, { recursive: true, force: true });
  }
});

function makeRegistry(
  diagnostics?: SessionDiagnosticsObserver,
  clock?: { now?: () => number; idleExpiryMs?: number },
): {
  registry: SessionRegistry;
  kernel: TestKernel;
} {
  const root = makeRoot();
  const kernel = new TestKernel();
  const registry = new SessionRegistry({
    admission: new TestAdmission(),
    hostId: 'test-host',
    brokerInstance: 'test-broker',
    limits: createDefaultLimits(),
    ...(diagnostics === undefined ? {} : { diagnostics }),
    runtime: {
      homeDir: os.homedir(),
      tmpRootDir: path.join(root, 'tmp'),
      policy: NodeReplSecurityPolicy.default(),
      readableRoots: [root],
      envBaseline: { PATH: process.env['PATH'] ?? '' },
      createAdapter: () => kernel,
      ...(clock?.now === undefined ? {} : { now: clock.now }),
      ...(clock?.idleExpiryMs === undefined
        ? {}
        : { idleExpiryMs: clock.idleExpiryMs }),
    },
  });
  return { registry, kernel };
}

const RID_BASE = Date.now();
function rid(sequence: number): string {
  return `r1.${RID_BASE}.${sequence.toString(16).padStart(32, '0')}`;
}

async function openSession(
  registry: SessionRegistry,
  sequence: number,
): Promise<string> {
  const opened = await registry.open({
    requestId: rid(sequence),
    cwd: makeRoot(),
  });
  expect(opened.ok).toBe(true);
  if (!opened.ok) throw new Error('open failed');
  return sessionHandle(opened.result.sessionId, opened.result.generation, {
    hostId: opened.result.hostId,
    brokerInstance: opened.result.brokerInstance,
  });
}

function ownerOf(registry: SessionRegistry, handle: string): Owner {
  const descriptor = registry.describe(handle);
  if (descriptor === null) throw new Error('session descriptor missing');
  return {
    hostId: descriptor.hostId,
    brokerInstance: descriptor.brokerInstance,
    sessionId: descriptor.sessionId,
    generation: descriptor.generation,
  };
}

describe('registry evaluation failure diagnostics', () => {
  it('reports one late kernel failure at the mutation boundary, not on reads', async () => {
    const errors: Array<Parameters<SessionDiagnosticsObserver['error']>[0]> =
      [];
    const observer: SessionDiagnosticsObserver = {
      timing() {
        throw new Error('not expected');
      },
      error(fact) {
        errors.push(fact);
      },
    };
    const { registry, kernel } = makeRegistry(observer);
    try {
      const handle = await openSession(registry, 1);
      const requestId = rid(2);
      const executing = registry.execute(handle, { requestId, code: '1 + 1' });

      await new Promise((resolve) => setTimeout(resolve, 0));
      expect(errors).toHaveLength(0);
      kernel.settleWith('error');

      const result = await executing;
      expect(result.ok).toBe(true);
      if (!result.ok) return;
      expect(result.result.terminal).toBe('failed');
      expect(errors).toHaveLength(1);
      expect(errors[0].code).toBe('INTERNAL');
      expect(errors[0].phase).toBe('running');
      expect(errors[0].requestId).toBe(requestId);
      expect(errors[0].owner?.sessionId).toBeTruthy();
      expect(errors[0].owner?.generation).toBe(1);

      await registry.status(handle, requestId);
      await registry.status(handle, requestId);
      expect(errors).toHaveLength(1);
    } finally {
      await registry.dispose();
    }
  });

  it('never lets a throwing observer affect the evaluation lifecycle', async () => {
    const throwing: SessionDiagnosticsObserver = {
      timing() {
        throw new Error('observer timing failure');
      },
      error() {
        throw new Error('observer error failure');
      },
    };
    const { registry, kernel } = makeRegistry(throwing);
    try {
      const handle = await openSession(registry, 3);
      const executing = registry.execute(handle, {
        requestId: rid(4),
        code: '2 + 2',
      });
      await new Promise((resolve) => setTimeout(resolve, 0));
      kernel.settleWith('error');
      const result = await executing;
      expect(result.ok).toBe(true);
      if (!result.ok) return;
      expect(result.result.terminal).toBe('failed');
    } finally {
      await registry.dispose();
    }
  });

  it('does not report a successful evaluation', async () => {
    const errors: Array<Parameters<SessionDiagnosticsObserver['error']>[0]> =
      [];
    const observer: SessionDiagnosticsObserver = {
      timing() {},
      error(fact) {
        errors.push(fact);
      },
    };
    const { registry, kernel } = makeRegistry(observer);
    try {
      const handle = await openSession(registry, 5);
      const executing = registry.execute(handle, {
        requestId: rid(6),
        code: '1',
      });
      await new Promise((resolve) => setTimeout(resolve, 0));
      kernel.settleWith('ok');
      const result = await executing;
      expect(result.ok).toBe(true);
      expect(errors).toEqual([]);
    } finally {
      await registry.dispose();
    }
  });
});

describe('registry owning-session expiry', () => {
  it('projects the active and refreshed expiry without renewing on read', async () => {
    let now = 1_000_000;
    const { registry } = makeRegistry(undefined, {
      now: () => now,
      idleExpiryMs: 60_000,
    });
    try {
      const handle = await openSession(registry, 20);
      const owner = ownerOf(registry, handle);
      expect(registry.describeOwner(owner)?.expiresAt).toBe(
        new Date(1_060_000).toISOString(),
      );
      now += 5_000;
      const updated = await registry.update(handle, {});
      expect(updated.ok).toBe(true);
      // Advance again so a renewing read would record a later expiry.
      now += 5_000;
      expect(registry.describeOwner(owner)?.expiresAt).toBe(
        new Date(1_065_000).toISOString(),
      );
      now += 5_000;
      expect(registry.describeOwner(owner)?.expiresAt).toBe(
        new Date(1_065_000).toISOString(),
      );
    } finally {
      await registry.dispose();
    }
  });

  it('returns null for a closed session and a stale generation', async () => {
    const { registry } = makeRegistry();
    try {
      const handle = await openSession(registry, 21);
      const owner = ownerOf(registry, handle);
      expect(registry.describeOwner(owner)?.expiresAt).not.toBeNull();
      const reset = await registry.reset(handle);
      expect(reset.ok).toBe(true);
      if (!reset.ok) return;
      expect(registry.describeOwner(owner)).toBeNull();
      const next: Owner = {
        hostId: reset.result.session.hostId,
        brokerInstance: reset.result.session.brokerInstance,
        sessionId: reset.result.session.sessionId,
        generation: reset.result.session.generation,
      };
      expect(registry.describeOwner(next)?.expiresAt).not.toBeNull();
      const closed = await registry.close(reset.result.session.handle);
      expect(closed.ok).toBe(true);
      expect(registry.describeOwner(next)).toBeNull();
    } finally {
      await registry.dispose();
    }
  });

  it('never reports proved cleanup certainty while completion is false', async () => {
    const { registry, kernel } = makeRegistry();
    try {
      const handle = await openSession(registry, 23);
      kernel.cleanupState = {
        complete: false,
        certainty: 'proved',
        pendingProcessIds: [],
      };
      const reset = await registry.reset(handle);
      expect(reset.ok).toBe(true);
      if (!reset.ok) return;
      expect(reset.result.cleanup.complete).toBe(false);
      expect(reset.result.cleanup.certainty).toBe('uncertain');
      expect(reset.result.cleanup.scope).toBeNull();
      const closed = await registry.close(reset.result.session.handle);
      expect(closed.ok).toBe(true);
      if (!closed.ok) return;
      expect(closed.result.cleanup.complete).toBe(false);
      expect(closed.result.cleanup.certainty).toBe('uncertain');
    } finally {
      await registry.dispose();
    }
  });

  it('returns null for an unknown or foreign owner', async () => {
    const { registry } = makeRegistry();
    try {
      const handle = await openSession(registry, 22);
      const owner = ownerOf(registry, handle);
      expect(
        registry.describeOwner({
          ...owner,
          sessionId: 's-11111111-1111-1111-1111-111111111111',
        }),
      ).toBeNull();
      expect(
        registry.describeOwner({ ...owner, hostId: 'other-host' }),
      ).toBeNull();
      expect(
        registry.describeOwner({ ...owner, brokerInstance: 'other-broker' }),
      ).toBeNull();
    } finally {
      await registry.dispose();
    }
  });

  it('retains the recorded expiry for an expired but not closed session', async () => {
    let now = 2_000_000;
    const { registry } = makeRegistry(undefined, {
      now: () => now,
      idleExpiryMs: 60_000,
    });
    try {
      const handle = await openSession(registry, 23);
      const owner = ownerOf(registry, handle);
      now += 61_000;
      const listed = await registry.list();
      expect(listed.ok).toBe(true);
      const expired = registry.describeOwner(owner);
      expect(expired?.state).toBe('expired');
      expect(expired?.expiresAt).toBe(new Date(2_060_000).toISOString());
    } finally {
      await registry.dispose();
    }
  });
});

describe('registry cached kernel usage', () => {
  const empty = { rssBytes: null, cpuMs: null, openHandles: null };

  it('publishes detached cached observations without dispatch or activity renewal', async () => {
    let now = 3_000_000;
    const { registry, kernel } = makeRegistry(undefined, { now: () => now });
    try {
      const handle = await openSession(registry, 30);
      const before = registry.describe(handle)!;
      expect(before.usage).toEqual(empty);
      kernel.observation = { rssBytes: 123456, cpuMs: 17, openHandles: null };
      now += 1000;
      const view = registry.describe(handle)!;
      expect(view.usage).toEqual(kernel.observation);
      view.usage.rssBytes = 0;
      expect(kernel.observation.rssBytes).toBe(123456);
      const listed = await registry.list();
      expect(listed.ok).toBe(true);
      if (!listed.ok) throw new Error('list failed');
      expect(listed.result.sessions[0].usage).toEqual(kernel.observation);
      expect(registry.describe(handle)?.lastActivityAt).toBe(
        before.lastActivityAt,
      );
      expect(before.lastActivityAt).toBe(new Date(3_000_000).toISOString());
      expect(before.protocolVersion).toBe('1.0');
      expect(registry.describe(handle)?.expiresAt).toBe(before.expiresAt);
      expect(kernel.pending).toHaveLength(0);
    } finally {
      await registry.dispose();
    }
  });

  it('hides a predecessor sample while reset is held and exposes only successor observations', async () => {
    const { registry, kernel } = makeRegistry();
    let releaseReset!: () => void;
    let enteredReset!: () => void;
    const held = new Promise<void>((resolve) => {
      releaseReset = resolve;
    });
    const entered = new Promise<void>((resolve) => {
      enteredReset = resolve;
    });
    kernel.beforeReset = async () => {
      enteredReset();
      await held;
    };
    try {
      const handle = await openSession(registry, 31);
      kernel.observation = { rssBytes: 100, cpuMs: 20, openHandles: null };
      expect(registry.describe(handle)?.usage).toEqual(kernel.observation);
      const resetting = registry.reset(handle);
      await entered;
      const reads = kernel.usageReads;
      const during = await registry.list();
      expect(during.ok).toBe(true);
      if (!during.ok) throw new Error('list failed');
      expect(during.result.sessions[0].generation).toBe(2);
      expect(during.result.sessions[0].usage).toEqual(empty);
      expect(kernel.usageReads).toBe(reads);
      expect(kernel.observation?.cpuMs).toBe(20);
      releaseReset();
      const reset = await resetting;
      expect(reset.ok).toBe(true);
      if (!reset.ok) throw new Error('reset failed');
      expect(reset.result.session.usage).toEqual(empty);
      const nextHandle = reset.result.session.handle;
      const executing = registry.execute(nextHandle, {
        requestId: rid(32),
        code: '1',
      });
      await new Promise((resolve) => setTimeout(resolve, 0));
      expect(kernel.pending).toHaveLength(1);
      kernel.observation = { rssBytes: 200, cpuMs: 1, openHandles: null };
      kernel.settleWith('ok');
      expect((await executing).ok).toBe(true);
      expect(registry.describe(nextHandle)?.usage).toEqual(kernel.observation);
      const closed = await registry.close(nextHandle);
      expect(closed.ok).toBe(true);
      expect(registry.describe(nextHandle)?.usage).toEqual(empty);
    } finally {
      releaseReset();
      await registry.dispose();
    }
  });

  it('omits failed or malformed optional observations without failing a descriptor', async () => {
    const { registry, kernel } = makeRegistry();
    try {
      const handle = await openSession(registry, 33);
      kernel.usageThrows = true;
      expect(registry.describe(handle)?.usage).toEqual(empty);
      kernel.usageThrows = false;
      for (const observation of [
        { rssBytes: NaN, cpuMs: 1, openHandles: null },
        { rssBytes: 1, cpuMs: -1, openHandles: null },
        { rssBytes: 1, cpuMs: 1, openHandles: 3 },
      ]) {
        kernel.observation = observation;
        expect(registry.describe(handle)?.usage).toEqual(empty);
      }
      kernel.observation = { rssBytes: 0, cpuMs: 0, openHandles: null };
      expect(registry.describe(handle)?.usage).toEqual(kernel.observation);
      expect(kernel.pending).toHaveLength(0);
    } finally {
      await registry.dispose();
    }
  });
});

it('describes the broker, kernel and native backend surfaces', async () => {
  const { registry } = makeRegistry();
  try {
    const handle = await openSession(registry, 900);
    const descriptor = registry.describe(handle);
    if (descriptor === null) throw new Error('session descriptor missing');
    expect(descriptor.backend.broker).toEqual({
      kind: 'typescript',
      version: descriptor.limits.protocolVersion,
    });
    expect(descriptor.backend.kernel).toEqual({
      kind: 'node-persistent',
      nodeVersion: process.version,
    });
    expect(descriptor.backend.native).toEqual({
      kind: 'node-reference',
      version: 'none',
      workerIncarnation: null,
      cleanupScope: null,
    });
  } finally {
    await registry.dispose();
  }
});

it('reports the named cwd and keeps two names for one directory distinct', async () => {
  const { registry } = makeRegistry();
  const target = makeRoot();
  const holder = makeRoot();
  const alias = path.join(holder, 'alias');
  fs.symlinkSync(
    target,
    alias,
    process.platform === 'win32' ? 'junction' : 'dir',
  );
  try {
    const named = await registry.open({ requestId: rid(910), cwd: alias });
    expect(named.ok).toBe(true);
    if (!named.ok) return;
    expect(named.result.cwd).toBe(alias);
    const direct = await registry.open({ requestId: rid(911), cwd: target });
    expect(direct.ok).toBe(true);
    if (!direct.ok) return;
    expect(direct.result.cwd).toBe(target);
    expect(direct.result.sessionId).not.toBe(named.result.sessionId);
  } finally {
    await registry.dispose();
    if (process.platform === 'win32') fs.rmdirSync(alias);
    else fs.unlinkSync(alias);
  }
});
