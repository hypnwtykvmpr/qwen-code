/**
 * H6 hostile probes: session lifecycle. Announced before writing in the H6
 * manifest (pin b08cd0fe, newFile).
 *
 * Contract under test: api.md:736-738 (response.session is one snapshot of a
 * resolved descriptor taken while the reply is constructed, populated on
 * SESSION_EXPIRED/CLOSED/GENERATION_STALE and null for unknown or foreign
 * handles and multi-session replies), api.md:1381-1399 (precedence: session
 * existence and generation before fresh semantic validation), api.md:1487 and
 * lifecycle.md:21-36,92-116 (one generation increment per reset or kernel
 * replacement; reset/close recovery only through list, resume and retained
 * inventory, never by reconstruction).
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
import { createDefaultLimits } from '../../src/io/limits.js';
import { ManagedOperationBroker } from '../../src/io/operations.js';
import { operationToolHandlers } from '../../src/io/operation-tools.js';
import { harness, spawnSpec } from '../../src/io/operations.broker.harness.js';
import type {
  LimitSet,
  OperationError,
  ResponseMetadata,
  SessionDescriptor,
  SessionId,
  ToolResult,
} from '../../src/io/types.js';
import type { NodeReplExecOutcome } from '../../src/kernel-manager.js';
import { NodeReplSecurityPolicy } from '../../src/security-policy.js';
import type {
  KernelControl,
  SessionResult,
} from '../../src/sessions/registry.js';
import { SessionRegistry, sessionHandle } from '../../src/sessions/registry.js';
import type { KernelControlResult } from '../../src/sessions/kernel-adapter.js';
import { registerSessionTools } from '../../src/sessions/tools.js';

const temporaryDirectories: string[] = [];
const RID_BASE = 1_700_000_000_000;

function rid(sequence: number): string {
  return `r1.${RID_BASE}.${sequence.toString(16).padStart(32, '0')}`;
}

function makeRoot(): string {
  const root = fs.mkdtempSync(path.join(os.tmpdir(), 'node-repl-h6-sessions-'));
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

/** Frozen-admission double: one durable commit per request, single-use token. */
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
  kernelReplaced = false,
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
      kernelReplaced,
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
  readonly manager = {
    getKernelPid: () => null,
    addModuleRoot: async (root: string) => ({
      path: root,
      added: true,
    }),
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

function makeRegistry(
  options: {
    admission?: AdmissionService;
    root?: string;
    limits?: LimitSet;
    now?: () => number;
    idleExpiryMs?: number;
    createAdapter?: () => KernelControl;
  } = {},
): { registry: SessionRegistry; root: string; admission: AdmissionService } {
  const root = options.root ?? makeRoot();
  const admission = options.admission ?? new DevelopmentAdmission();
  const registry = new SessionRegistry({
    admission,
    hostId: 'development-host',
    brokerInstance: 'development-broker',
    limits: options.limits ?? createDefaultLimits(),
    runtime: {
      homeDir: os.homedir(),
      tmpRootDir: path.join(root, 'repl-tmp'),
      policy: NodeReplSecurityPolicy.default(),
      readableRoots: [root],
      envBaseline: { PATH: process.env['PATH'] ?? '' },
      ...(options.now === undefined ? {} : { now: options.now }),
      ...(options.idleExpiryMs === undefined
        ? {}
        : { idleExpiryMs: options.idleExpiryMs }),
      ...(options.createAdapter === undefined
        ? {}
        : { createAdapter: () => options.createAdapter!() }),
    },
  });
  return { registry, root, admission };
}

function expectOk<T>(
  result: SessionResult<T>,
  label: string,
): asserts result is { ok: true; result: T } {
  if (!result.ok) {
    throw new Error(`${label}: ${JSON.stringify(result.error)}`);
  }
}

function handleOwner(
  descriptor: Pick<SessionDescriptor, 'hostId' | 'brokerInstance'>,
): { hostId: string; brokerInstance: string } {
  return {
    hostId: descriptor.hostId,
    brokerInstance: descriptor.brokerInstance,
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

type Slot = ResponseMetadata['session'];

function slotOf(result: ToolResult<unknown>): Slot {
  return result.response.session;
}

function structured(result: unknown): ToolResult<unknown> {
  return (result as { structuredContent: ToolResult<unknown> })
    .structuredContent;
}

const UNKNOWN_SESSION = 's-11111111-1111-7111-8111-111111111111' as SessionId;

describe('H6 session lifecycle probes', () => {
  it('samples response.session while the reply is constructed, not before the call', async () => {
    let now = 10_000;
    const fake = new FakeKernel();
    const { registry, root, admission } = makeRegistry({
      now: () => now,
      idleExpiryMs: 100,
      createAdapter: () => fake,
    });
    const { backend, output } = await harness();
    const broker = new ManagedOperationBroker({
      registry,
      admission,
      output,
      backend,
    });
    const handlers = operationToolHandlers({ registry, broker });
    try {
      const opened = await registry.open({ requestId: rid(1), cwd: root });
      expectOk(opened, 'open');
      const handle = opened.result.handle;

      // Null for an unknown handle, even after the call resolves it.
      const unknown = await handlers.io_list({
        session: sessionHandle(UNKNOWN_SESSION, 1, handleOwner(opened.result)),
      });
      expect(unknown.ok ? 'accepted' : unknown.error.code).toBe(
        'SESSION_UNKNOWN',
      );
      expect(slotOf(unknown)).toBeNull();

      // A foreign handle is null as well, and fails at the broker fence.
      const foreign = await handlers.io_list({
        session: sessionHandle(
          opened.result.sessionId,
          opened.result.generation,
          {
            hostId: 'foreign-host',
            brokerInstance: 'foreign-broker',
          },
        ),
      });
      expect(foreign.ok ? 'accepted' : foreign.error.code).toBe(
        'SESSION_WRONG_BROKER',
      );
      expect(slotOf(foreign)).toBeNull();

      // A stale handle is refusable and its slot still names the current one.
      const reset = await registry.reset(handle);
      expectOk(reset, 'reset');
      const stale = await handlers.io_list({ session: handle });
      expect(stale.ok ? 'accepted' : stale.error.code).toBe(
        'SESSION_GENERATION_STALE',
      );
      expect(slotOf(stale)?.owner.generation).toBe(
        reset.result.session.generation,
      );

      // api.md:736: the slot is the resolved snapshot. io_run's own admission
      // refreshes the idle clock, expires the session and returns
      // SESSION_EXPIRED, so the slot must be the expired descriptor, not the
      // unrefreshed open one captured before the call.
      now += 101;
      const expired = await handlers.io_run({
        session: reset.result.session.handle,
        requestId: rid(2),
        spec: spawnSpec(),
      });
      expect(expired.ok ? 'accepted' : expired.error.code).toBe(
        'SESSION_EXPIRED',
      );
      expect(slotOf(expired)?.state).toBe('expired');
      expect(slotOf(expired)?.owner.generation).toBe(
        reset.result.session.generation,
      );
    } finally {
      await broker.dispose();
      await registry.dispose();
    }
  });

  it('counts one generation increment when a cancel loses the replacement race', async () => {
    const limits = createDefaultLimits();
    limits.cancellation.gracefulMs = 1_000;
    const fake = new FakeKernel();
    fake.ignoreAbort = true;
    const { registry, root } = makeRegistry({
      limits,
      createAdapter: () => fake,
    });
    const opened = await registry.open({ requestId: rid(10), cwd: root });
    expectOk(opened, 'open');
    const handle = opened.result.handle;
    const requestId = rid(11);
    const executing = registry.execute(handle, {
      requestId,
      code: 'blocked',
    });
    await waitFor(() => fake.pending.length === 1);
    const cancelling = registry.cancel(handle, requestId);
    await new Promise((resolve) => setTimeout(resolve, 20));
    // The manager replaces the kernel during the body, before the cancel grace
    // elapses. lifecycle.md:21-36: reset or kernel replacement increments the
    // generation once, and api.md:1487 says the cancel reports that generation.
    fake.generation += 1;
    fake.settle(0, outcome('ok', '', true));
    const cancelled = await cancelling;
    expect(cancelled.ok).toBe(true);
    if (cancelled.ok) {
      expect(cancelled.result.generation).toBe(2);
    }
    expect(registry.describe(handle)?.generation).toBe(2);
    await executing;
    await registry.dispose();
  });

  it('refuses update on session state before fresh cwd validation', async () => {
    const fake = new FakeKernel();
    const { registry, root } = makeRegistry({ createAdapter: () => fake });
    const missing = path.join(root, 'missing-cwd');
    try {
      const closedOpened = await registry.open({
        requestId: rid(20),
        cwd: root,
      });
      expectOk(closedOpened, 'open');
      const closed = await registry.close(closedOpened.result.handle);
      expectOk(closed, 'close');
      const onClosed = await registry.update(closedOpened.result.handle, {
        cwd: missing,
      });
      expect(onClosed.ok ? 'accepted' : onClosed.error.code).toBe(
        'SESSION_CLOSED',
      );

      const staleOpened = await registry.open({
        requestId: rid(21),
        cwd: root,
      });
      expectOk(staleOpened, 'open');
      const staleHandle = staleOpened.result.handle;
      const reset = await registry.reset(staleOpened.result.handle);
      expectOk(reset, 'reset');
      const onStale = await registry.update(staleHandle, { cwd: missing });
      expect(onStale.ok ? 'accepted' : onStale.error.code).toBe(
        'SESSION_GENERATION_STALE',
      );
    } finally {
      await registry.dispose();
    }

    let now = 20_000;
    const expiredFake = new FakeKernel();
    const expired = makeRegistry({
      root,
      now: () => now,
      idleExpiryMs: 100,
      createAdapter: () => expiredFake,
    });
    try {
      const expiredOpened = await expired.registry.open({
        requestId: rid(22),
        cwd: root,
      });
      expectOk(expiredOpened, 'open');
      now += 101;
      const onExpired = await expired.registry.update(
        expiredOpened.result.handle,
        { cwd: missing },
      );
      expect(onExpired.ok ? 'accepted' : onExpired.error.code).toBe(
        'SESSION_EXPIRED',
      );
    } finally {
      await expired.registry.dispose();
    }
  });

  it('resumes a recovery generation and never resurrects an unusable session', async () => {
    const fake = new FakeKernel();
    const { registry, root } = makeRegistry({ createAdapter: () => fake });
    try {
      const opened = await registry.open({ requestId: rid(30), cwd: root });
      expectOk(opened, 'open');
      const first = opened.result;
      const reset = await registry.reset(first.handle);
      expectOk(reset, 'reset');
      const resumed = await registry.resume(first.handle);
      expectOk(resumed, 'resume after reset');
      expect(resumed.result.generation).toBe(first.generation + 1);
      expect(resumed.result.state).toBe('open');
      expect(resumed.result.expiresAt).not.toBeNull();

      // Resume is exempt from fencing only for a generation the broker minted;
      // an impossible future generation stays stale, as io_list already is.
      const future = await registry.resume(
        sessionHandle(
          first.sessionId,
          first.generation + 9,
          handleOwner(first),
        ),
      );
      expect(future.ok ? 'accepted' : future.error.code).toBe(
        'SESSION_GENERATION_STALE',
      );

      const closed = await registry.close(resumed.result.handle);
      expectOk(closed, 'close');
      const afterClose = await registry.resume(resumed.result.handle);
      expect(afterClose.ok ? 'accepted' : afterClose.error.code).toBe(
        'SESSION_CLOSED',
      );

      const foreign = await registry.resume(
        sessionHandle(first.sessionId, first.generation, {
          hostId: 'foreign-host',
          brokerInstance: 'foreign-broker',
        }),
      );
      expect(foreign.ok ? 'accepted' : foreign.error.code).toBe(
        'SESSION_WRONG_BROKER',
      );
      const unknown = await registry.resume(
        sessionHandle(UNKNOWN_SESSION, 1, handleOwner(first)),
      );
      expect(unknown.ok ? 'accepted' : unknown.error.code).toBe(
        'SESSION_UNKNOWN',
      );
    } finally {
      await registry.dispose();
    }

    let now = 30_000;
    const expiring = makeRegistry({
      root,
      now: () => now,
      idleExpiryMs: 100,
      createAdapter: () => new FakeKernel(),
    });
    try {
      const opened = await expiring.registry.open({
        requestId: rid(31),
        cwd: root,
      });
      expectOk(opened, 'open');
      now += 101;
      const expired = await expiring.registry.resume(opened.result.handle);
      expect(expired.ok ? 'accepted' : expired.error.code).toBe(
        'SESSION_EXPIRED',
      );
    } finally {
      await expiring.registry.dispose();
    }
  });

  it('recovers a lost reset or close reply only through list, resume and retained inventory', async () => {
    const fake = new FakeKernel();
    const { registry, root } = makeRegistry({ createAdapter: () => fake });
    try {
      const opened = await registry.open({ requestId: rid(40), cwd: root });
      expectOk(opened, 'open');
      const before = opened.result;
      const reset = await registry.reset(before.handle);
      expectOk(reset, 'reset');
      const listed = await registry.list({ includeClosed: true });
      expectOk(listed, 'list');
      expect(
        listed.result.sessions.some(
          (session) =>
            session.sessionId === before.sessionId &&
            session.generation === reset.result.session.generation,
        ),
      ).toBe(true);
      const resumed = await registry.resume(before.handle);
      expectOk(resumed, 'resume');
      const stale = registry.validateManagedHandle(before.handle);
      expect(stale.ok ? 'accepted' : stale.error.code).toBe(
        'SESSION_GENERATION_STALE',
      );
      const current = registry.validateManagedHandle(resumed.result.handle);
      expectOk(current, 'current handle');

      const closed = await registry.close(resumed.result.handle);
      expectOk(closed, 'close');
      const closedList = await registry.list({ includeClosed: true });
      expectOk(closedList, 'closed list');
      const record = closedList.result.sessions.find(
        (session) => session.sessionId === before.sessionId,
      );
      expect(record?.state).toBe('closed');
      expect(record?.expiresAt).toBeNull();
      // Retained observation stays addressable after close at the current
      // generation; only execution and state changes are refused.
      const retained = registry.validateManagedHandle(resumed.result.handle);
      expectOk(retained, 'closed retained handle');
    } finally {
      await registry.dispose();
    }
  });

  it('populates response.session exactly where the slot rule says', async () => {
    const fake = new FakeKernel();
    const { registry, root } = makeRegistry({ createAdapter: () => fake });
    const server = new McpServer({ name: 'h6-slot', version: '1.0.0' });
    registerSessionTools(server, { registry });
    const [clientTransport, serverTransport] =
      InMemoryTransport.createLinkedPair();
    await server.connect(serverTransport);
    const client = new Client({ name: 'h6-slot-client', version: '1.0.0' });
    await client.connect(clientTransport);
    try {
      const opened = await registry.open({ requestId: rid(50), cwd: root });
      expectOk(opened, 'open');

      // Multi-session replies carry no session slot (api.md:736).
      const list = structured(
        await client.callTool({ name: 'session_list', arguments: {} }),
      );
      expect(slotOf(list)).toBeNull();

      // Unknown handle: null. Older generation: the current descriptor.
      const unknown = structured(
        await client.callTool({
          name: 'session_resume',
          arguments: {
            session: sessionHandle(
              UNKNOWN_SESSION,
              1,
              handleOwner(opened.result),
            ),
          },
        }),
      );
      expect(unknown.ok).toBe(false);
      expect(slotOf(unknown)).toBeNull();

      const reset = await registry.reset(opened.result.handle);
      expectOk(reset, 'reset');
      const stale = structured(
        await client.callTool({
          name: 'session_resume',
          arguments: { session: opened.result.handle },
        }),
      );
      expect(stale.ok).toBe(true);
      expect(slotOf(stale)?.owner.generation).toBe(
        reset.result.session.generation,
      );

      // A successful close supplies the post-transition descriptor.
      const closed = structured(
        await client.callTool({
          name: 'session_close',
          arguments: { session: reset.result.session.handle },
        }),
      );
      expect(closed.ok).toBe(true);
      expect(slotOf(closed)?.state).toBe('closed');
      expect(slotOf(closed)?.expiresAt).toBeNull();

      const repeat = structured(
        await client.callTool({
          name: 'session_close',
          arguments: { session: reset.result.session.handle },
        }),
      );
      expect(repeat.ok).toBe(false);
      if (!repeat.ok) {
        expect(repeat.error.code).toBe('SESSION_CLOSED');
      }
      expect(slotOf(repeat)?.state).toBe('closed');
    } finally {
      await client.close();
      await server.close();
      await registry.dispose();
    }
  });
});
