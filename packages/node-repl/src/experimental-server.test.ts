import { randomBytes } from 'node:crypto';
import { spawn } from 'node:child_process';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { Client } from '@modelcontextprotocol/sdk/client/index.js';
import { InMemoryTransport } from '@modelcontextprotocol/sdk/inMemory.js';
import {
  CallToolResultSchema,
  type JSONRPCMessage,
} from '@modelcontextprotocol/sdk/types.js';
import { afterEach, describe, expect, it, vi } from 'vitest';
import {
  createExperimentalNodeReplMcpServer,
  nativeTerminalDetail,
  ExperimentalStartupFailure,
} from './experimental-server.js';
import * as drainStoreModule from './io/drain-store.js';
import * as drainControllerModule from './io/drain-controller.js';
import * as nativeExecutionModule from './io/native-execution.js';
import * as shellEnginesModule from './io/shell-engines.js';
import { ProcessBackendRouter } from './io/process-backend-router.js';
import { JournalStore } from './io/journal.js';
import {
  readDrainControlEndpoint,
  callDrainControlEndpoint,
} from './io/drain-control-transport.js';
import { runDrainCli } from './io/drain-cli.js';
import { resolveExperimentalStateDirectory } from './experimental.js';
import { createDefaultLimits } from './io/limits.js';
import { descriptorHandle, sessionHandle } from './sessions/handles.js';
import type { AdmissionRecord } from './io/admission-types.js';
import type {
  CapabilitiesResult,
  CapabilitySet,
  DiagnosticBundle,
  DrainStatus,
  JsCancelResult,
  JsResult,
  JsStatus,
  SessionCloseResult,
  LookupResult,
  OperationStatus,
  SessionDescriptor,
  ToolResult,
} from './io/types.js';

const roots: string[] = [];
function fixture(): string {
  const root = fs.mkdtempSync(path.join(os.tmpdir(), 'experimental-mcp-'));
  roots.push(root);
  return root;
}
function context(root: string) {
  return {
    cwd: root,
    homeDir: os.homedir(),
    tmpRootDir: path.join(root, 'kernels'),
    readableRoots: [root],
    moduleRoots: [path.join(root, 'vendor', 'node_modules')],
  };
}
function requestId(timestamp: number): string {
  return `r1.${timestamp}.${randomBytes(16).toString('hex')}`;
}
function payload<T>(value: unknown): T {
  const result = CallToolResultSchema.parse(value);
  const envelope = result.structuredContent as ToolResult<T> | undefined;
  expect({ envelope, content: result.content }).toMatchObject({
    envelope: { ok: true },
  });
  if (!envelope?.ok) throw new Error('Expected successful canonical result.');
  return envelope.result;
}
afterEach(() => {
  for (const root of roots.splice(0))
    fs.rmSync(root, { recursive: true, force: true });
});

describe('experimental MCP endpoint development integration', () => {
  it.each([
    ['selected terminal backend', 'rust', true, null, true],
    ['older native bundle', 'rust', false, null, false],
    ['reference byte backend', 'node-reference', false, null, false],
    ['missing native backend', 'missing', false, null, false],
    [
      'missing terminal allocation',
      'rust',
      true,
      'allocateTerminalStreams',
      false,
    ],
    ['missing terminal spawn', 'rust', true, 'spawnTerminal', false],
    ['missing terminal resize', 'rust', true, 'resizeTerminal', false],
    ['missing terminal close', 'rust', true, 'closeTerminal', false],
  ] as const)(
    'reports coherent terminal capabilities for %s without starting a worker',
    async (_label, kind, protocol, missingMethod, supported) => {
      const root = fixture();
      const createWorker = vi.fn(() => {
        throw new Error('Capability observation must not create a worker.');
      });
      const backend =
        kind === 'missing'
          ? null
          : new ProcessBackendRouter({
              maxWorkers: 1,
              capabilities: () => ({
                byteSpawn: true,
                ...(protocol ? { terminalProtocol: 1 as const } : {}),
                ownership: 'job',
                clock: { kind: 'monotonic', suspendAware: true },
                deadlineEnforcedNatively: true,
                detail: 'Selected fixture backend.',
              }),
              clock: () => ({
                capability: { kind: 'monotonic', suspendAware: true },
                nowMs: () => 1_000,
              }),
              create: createWorker,
            });
      if (backend !== null && missingMethod !== null)
        Object.defineProperty(backend, missingMethod, { value: undefined });
      const detail =
        kind === 'missing'
          ? 'The selected native artifact is unavailable.'
          : 'Selected fixture backend.';
      const native = vi
        .spyOn(nativeExecutionModule, 'createNativeExecution')
        .mockReturnValue({
          backend,
          detail,
          descriptor: {
            kind: kind === 'missing' ? 'node-reference' : kind,
            version: 'fixture',
            workerIncarnation: null,
            cleanupScope: backend === null ? null : 'job',
          },
          endpointIdentityAvailable: false,
          nativePipesAvailable: false,
          oneWayPipesAvailable: false,
        });
      const discovery = vi
        .spyOn(shellEnginesModule, 'discoverShellEngines')
        .mockResolvedValue({
          engines: [],
          resolve: async () => ({
            ok: false,
            error: {
              code: 'CAPABILITY_UNAVAILABLE',
              phase: 'launch',
              message: 'No fixture shell.',
              retryable: false,
            },
          }),
          dispose: async () => ({ complete: true, pending: [] }),
        });
      let runtime:
        | Awaited<ReturnType<typeof createExperimentalNodeReplMcpServer>>
        | undefined;
      const client = new Client({
        name: 'terminal-capabilities',
        version: '1',
      });
      try {
        runtime = await createExperimentalNodeReplMcpServer(context(root), {
          stateDirectory: path.join(root, 'state'),
          envBaseline: {},
          preloadCua: false,
        });
        const [a, b] = InMemoryTransport.createLinkedPair();
        await runtime.server.connect(b);
        await client.connect(a);
        const result = payload<CapabilitiesResult>(
          await client.callTool({
            name: 'io_capabilities',
            arguments: {},
          }),
        );
        const feature = result.capabilities.features['io.terminal'];
        expect(result.terminal.supported).toBe(supported);
        expect(feature.supported).toBe(supported);
        expect(result.terminal.detail).toBe(feature.detail);
        if (kind === 'missing') expect(result.terminal.detail).toBe(detail);
        expect(createWorker).not.toHaveBeenCalled();
      } finally {
        try {
          await client.close();
          await runtime?.dispose();
          await runtime?.server.close();
        } finally {
          discovery.mockRestore();
          native.mockRestore();
        }
      }
    },
  );

  it('shares one live drain epoch between the local CLI and MCP and removes its exact endpoint on close', async () => {
    const root = fixture();
    const stateDirectory = path.join(root, 'state');
    const runtime = await createExperimentalNodeReplMcpServer(context(root), {
      stateDirectory,
      nativeRoot: path.join(root, 'absent-native'),
      envBaseline: {},
      preloadCua: false,
      controlEnabled: true,
    });
    const client = new Client({ name: 'drain-shared-cli', version: '1' });
    const [a, b] = InMemoryTransport.createLinkedPair();
    const cli = async (args: string[]) => {
      let output = '';
      let diagnostic = '';
      const code = await runDrainCli([...args, '--json'], {
        stateDirectory,
        stdout: {
          write(text) {
            output += text;
          },
        },
        stderr: {
          write(text) {
            diagnostic += text;
          },
        },
      });
      expect({ code, output, diagnostic }).toMatchObject({ code: 0 });
      const envelope: ToolResult<DrainStatus> = JSON.parse(output);
      expect(envelope.ok).toBe(true);
      if (!envelope.ok) throw envelope.error;
      return { value: envelope.result, diagnostic };
    };
    try {
      await runtime.server.connect(b);
      await client.connect(a);
      const endpoint = await readDrainControlEndpoint(stateDirectory);
      const capability = payload<{
        retryTimestamp: number;
        installationId: string;
      }>(
        await callDrainControlEndpoint(
          endpoint,
          { id: 'cap', method: 'capabilities', params: {} },
          { timeoutMs: 30_000 },
        ),
      );
      expect(capability.installationId).toBe(runtime.admission.installationId);
      expect(capability.retryTimestamp).toBeGreaterThan(0);
      const began = await cli([
        'begin',
        '--deadline-ms',
        '60000',
        '--on-deadline',
        'abort',
      ]);
      expect(began.diagnostic).toContain(began.value.requestId);
      const status = payload<DrainStatus>(
        await client.callTool({
          name: 'drain_status',
          arguments: { drainId: began.value.drainId },
        }),
      );
      expect(status).toMatchObject({
        drainId: began.value.drainId,
        admission: 'stopped',
        committed: 'none',
      });
      // A fresh admission during the drain is refused with the advisory retry
      // window and the owning drain identity.
      const refused = await client.callTool({
        name: 'session_open',
        arguments: {
          requestId: requestId(runtime.admission.retryTimestamp()),
          cwd: root,
        },
      });
      expect(refused.structuredContent).toMatchObject({
        ok: false,
        error: {
          code: 'CAPACITY_EXCEEDED',
          phase: 'admission',
          retryable: true,
          retryAfterMs: 250,
          dimension: 'drain',
          drainId: began.value.drainId,
        },
      });
      const aborted = payload<DrainStatus>(
        await client.callTool({
          name: 'drain_abort',
          arguments: { drainId: began.value.drainId },
        }),
      );
      expect(aborted).toMatchObject({ committed: 'abort', admission: 'open' });
      const seen = await cli(['status', '--drain-id', began.value.drainId]);
      expect(seen.value).toMatchObject({
        drainId: began.value.drainId,
        committed: 'abort',
        admission: 'open',
      });
      const lookup = payload<LookupResult>(
        await callDrainControlEndpoint(
          endpoint,
          {
            id: 'lookup',
            method: 'io_lookup',
            params: { requestId: began.value.requestId },
          },
          { timeoutMs: 30_000 },
        ),
      );
      expect(lookup).toMatchObject({
        lookupKind: 'drain',
        drain: { drainId: began.value.drainId, committed: 'abort' },
      });
    } finally {
      await client.close();
      await runtime.dispose();
      await runtime.server.close();
    }
    await expect(readDrainControlEndpoint(stateDirectory)).rejects.toThrow();
    const journal = await JournalStore.open({ directory: stateDirectory });
    await journal.close();
  });

  it('retains a failed-start cleanup continuation and installation lock until a proved retry', async () => {
    const root = fixture();
    const directory = path.join(root, 'state');
    const open = drainStoreModule.openDrainControlStore;
    const create = drainControllerModule.createDrainController;
    let allowClose = false;
    const startupError = {
      code: 'CONTROL_CAPACITY',
      phase: 'drain',
      message: 'injected startup refusal',
      retryable: true,
      certainty: 'proved',
      retained: null,
    } as const;
    const cleanupError = {
      code: 'CONTROL_CAPACITY',
      phase: 'drain',
      message: 'injected close pending',
      retryable: true,
      certainty: 'uncertain',
      retained: null,
    } as const;
    const opening = vi
      .spyOn(drainStoreModule, 'openDrainControlStore')
      .mockImplementation(async (options) => {
        const store = await open(options);
        const close = store.close.bind(store);
        store.close = async () =>
          allowClose ? close() : { ok: false, error: cleanupError };
        return store;
      });
    const creating = vi
      .spyOn(drainControllerModule, 'createDrainController')
      .mockImplementation(async (options) => {
        const result = await create(options);
        if (!result.ok) return result;
        await result.value.close();
        return { ok: false, error: startupError };
      });
    let retained: ExperimentalStartupFailure | undefined;
    try {
      try {
        await createExperimentalNodeReplMcpServer(context(root), {
          stateDirectory: directory,
          nativeRoot: path.join(root, 'absent-native'),
          envBaseline: {},
          preloadCua: false,
        });
        throw new Error('Expected startup failure');
      } catch (error) {
        expect(error).toBeInstanceOf(ExperimentalStartupFailure);
        if (!(error instanceof ExperimentalStartupFailure)) throw error;
        retained = error;
      }
      expect(retained.errors).toEqual([startupError, cleanupError]);
      await expect(JournalStore.open({ directory })).rejects.toMatchObject({
        code: 'installation-locked',
      });
      allowClose = true;
      await retained.retryCleanup();
      const reopened = await JournalStore.open({ directory });
      await reopened.close();
    } finally {
      allowClose = true;
      await retained?.retryCleanup();
      creating.mockRestore();
      opening.mockRestore();
    }
  });

  it('drain controls stop fresh admission, preserve retained recovery and reopen without replay after restart', async () => {
    const root = fixture();
    const options = {
      stateDirectory: path.join(root, 'state'),
      nativeRoot: path.join(root, 'absent-native'),
      envBaseline: {},
      preloadCua: false,
    };
    const runtime = await createExperimentalNodeReplMcpServer(
      context(root),
      options,
    );
    const client = new Client({ name: 'drain-integration', version: '1' });
    const [a, b] = InMemoryTransport.createLinkedPair();
    const call = async (name: string, args: Record<string, unknown> = {}) =>
      CallToolResultSchema.parse(
        await client.callTool({ name, arguments: args }, CallToolResultSchema),
      );
    const drainRequest = requestId(runtime.admission.retryTimestamp());
    const interruptedRequest = requestId(runtime.admission.retryTimestamp());
    let first!: DrainStatus;
    try {
      await runtime.server.connect(b);
      await client.connect(a);
      const open = {
        requestId: requestId(runtime.admission.retryTimestamp()),
        cwd: root,
      };
      const session = payload<SessionDescriptor>(
        await call('session_open', open),
      );
      first = payload<DrainStatus>(
        await call('drain_begin', {
          requestId: drainRequest,
          deadlineMs: 60000,
          onDeadline: 'abort',
        }),
      );
      expect(first).toMatchObject({
        state: 'stopped',
        admission: 'stopped',
        committed: 'none',
        cleanup: { complete: true, pending: [] },
        remaining: { total: 0 },
      });
      expect(
        (
          await call('session_open', {
            requestId: requestId(runtime.admission.retryTimestamp()),
            cwd: root,
          })
        ).structuredContent,
      ).toMatchObject({
        ok: false,
        error: { code: 'CAPACITY_EXCEEDED', dimension: 'drain' },
      });
      expect(
        payload<SessionDescriptor>(await call('session_open', open)).handle,
      ).toBe(session.handle);
      expect(
        payload<DrainStatus>(
          await call('drain_begin', {
            requestId: drainRequest,
            deadlineMs: 60000,
            onDeadline: 'abort',
          }),
        ).drainId,
      ).toBe(first.drainId);
      expect(
        payload<DiagnosticBundle>(await call('io_diagnose')).drain,
      ).toMatchObject({ active: { drainId: first.drainId }, retained: 1 });
      expect(
        payload<DrainStatus>(
          await call('drain_finish', {
            drainId: first.drainId,
            cancelRemaining: false,
          }),
        ),
      ).toMatchObject({ committed: 'finish', admission: 'stopped' });
      expect(
        payload<DrainStatus>(
          await call('drain_abort', { drainId: first.drainId }),
        ).committed,
      ).toBe('finish');
      expect(
        payload<DrainStatus>(
          await call('drain_resume', { drainId: first.drainId }),
        ).admission,
      ).toBe('open');
      const second = payload<DrainStatus>(
        await call('drain_begin', {
          requestId: requestId(runtime.admission.retryTimestamp()),
          deadlineMs: 60000,
          onDeadline: 'abort',
        }),
      );
      expect(
        (await call('drain_resume', { drainId: first.drainId }))
          .structuredContent,
      ).toMatchObject({
        ok: false,
        error: { code: 'DRAIN_EPOCH_STALE' },
        status: { drainId: first.drainId },
      });
      expect(
        payload<DrainStatus>(
          await call('drain_abort', { drainId: second.drainId }),
        ),
      ).toMatchObject({ committed: 'abort', admission: 'open' });
      expect(
        payload<DrainStatus>(
          await call('drain_begin', {
            requestId: interruptedRequest,
            deadlineMs: 60000,
            onDeadline: 'cancel',
          }),
        ),
      ).toMatchObject({ committed: 'none', admission: 'stopped' });
    } finally {
      await client.close();
      await runtime.server.close();
      await runtime.dispose();
    }
    const restarted = await createExperimentalNodeReplMcpServer(
      context(root),
      options,
    );
    const secondClient = new Client({ name: 'drain-recovery', version: '1' });
    const [c, d] = InMemoryTransport.createLinkedPair();
    try {
      await restarted.server.connect(d);
      await secondClient.connect(c);
      const lookup = payload<LookupResult>(
        await secondClient.callTool({
          name: 'io_lookup',
          arguments: { requestId: drainRequest },
        }),
      );
      expect(lookup).toMatchObject({
        lookupKind: 'drain',
        drain: {
          drainId: first.drainId,
          brokerInstance: first.brokerInstance,
          state: 'finished',
          committed: 'finish',
        },
      });
      expect(
        payload<LookupResult>(
          await secondClient.callTool({
            name: 'io_lookup',
            arguments: { requestId: interruptedRequest },
          }),
        ),
      ).toMatchObject({
        lookupKind: 'drain',
        drain: { state: 'reconciled', committed: 'none', admission: 'open' },
      });
      const stale = await secondClient.callTool({
        name: 'drain_resume',
        arguments: { drainId: first.drainId },
      });
      expect(stale.structuredContent).toMatchObject({
        ok: false,
        error: { code: 'DRAIN_EPOCH_STALE' },
        status: { drainId: first.drainId },
      });
      expect(restarted.drain.diagnosticSnapshot().active).toBeNull();
      expect(
        payload<SessionDescriptor>(
          await secondClient.callTool({
            name: 'session_open',
            arguments: {
              requestId: requestId(restarted.admission.retryTimestamp()),
              cwd: root,
            },
          }),
        ).state,
      ).toBe('open');
    } finally {
      await secondClient.close();
      await restarted.server.close();
      await restarted.dispose();
    }
  }, 20000);

  it('I45 observes SDK boundary failures with exact owner attribution and no retained replay', async () => {
    const root = fixture();
    const sentinel = 'private-sdk-argument';
    const runtime = await createExperimentalNodeReplMcpServer(context(root), {
      stateDirectory: path.join(root, 'state'),
      nativeRoot: path.join(root, 'absent-native'),
      envBaseline: {},
      preloadCua: false,
    });
    const client = new Client({
      name: 'diagnostic-sdk-development',
      version: '1',
    });
    const [clientSide, serverSide] = InMemoryTransport.createLinkedPair();
    const call = async (name: string, args: Record<string, unknown> = {}) =>
      CallToolResultSchema.parse(
        await client.callTool({ name, arguments: args }, CallToolResultSchema),
      );
    try {
      await runtime.server.connect(serverSide);
      await client.connect(clientSide);
      const session = payload<SessionDescriptor>(
        await call('session_open', {
          requestId: requestId(runtime.admission.retryTimestamp()),
          cwd: root,
        }),
      );
      const failed = await call('js', {
        session: session.handle,
        code: 42,
        requestId: sentinel,
      });
      // A rejected argument is structural validation, so the caller gets the
      // documented ARGUMENT_INVALID with the offending field named. The
      // boundary observation records that same converted fact: one admission
      // rejection, one diagnostic entry, identical code and phase.
      expect(failed.structuredContent).toMatchObject({
        ok: false,
        error: {
          code: 'ARGUMENT_INVALID',
          phase: 'admission',
          dimension: 'code',
        },
      });
      const selected = payload<DiagnosticBundle>(
        await call('io_diagnose', { session: session.handle }),
      );
      expect(selected.recentErrors).toEqual([
        expect.objectContaining({
          code: 'ARGUMENT_INVALID',
          phase: 'admission',
        }),
      ]);
      // The rendering stage is host-observed and declared. The native stages
      // have no producer without a native backend, so they are unavailable,
      // not zero.
      expect(selected.timings).toContainEqual({
        stage: 'rendering',
        samples: 0,
        p50Ms: null,
        p95Ms: null,
      });
      expect(selected.coverage?.timingsUnavailable).not.toContain('rendering');
      expect(selected.coverage?.timingsUnavailable).toEqual(
        expect.arrayContaining([
          'launch',
          'cleanup',
          'native-dispatch',
          'first-byte',
        ]),
      );
      expect(JSON.stringify(selected)).not.toContain(sentinel);
      expect(JSON.stringify(selected)).not.toContain(root);

      // A foreign handle is unscoped even when its session id matches.
      await call('unknown-tool', {
        session: descriptorHandle({ ...session, hostId: 'foreign-host' }),
      });
      const global = payload<DiagnosticBundle>(await call('io_diagnose'));
      expect(global.recentErrors).toHaveLength(2);
      expect(
        payload<DiagnosticBundle>(
          await call('io_diagnose', { session: session.handle }),
        ).recentErrors,
      ).toEqual(selected.recentErrors);

      // Existing structured failures and diagnostic reads are observations,
      // including repeating the same failed request, not new SDK failures.
      for (let attempt = 0; attempt < 2; attempt++) {
        expect(
          (await call('io_diagnose', { session: 'malformed' }))
            .structuredContent,
        ).toMatchObject({ ok: false, error: { code: 'ARGUMENT_INVALID' } });
      }
      expect(
        payload<DiagnosticBundle>(await call('io_diagnose')).recentErrors,
      ).toEqual(global.recentErrors);
    } finally {
      await client.close();
      await runtime.dispose();
      await runtime.server.close();
    }
  });

  it('I45 registers real read-only diagnostics over retained sessions and owning ledgers', async () => {
    const root = fixture();
    const runtime = await createExperimentalNodeReplMcpServer(context(root), {
      stateDirectory: path.join(root, 'state'),
      nativeRoot: path.join(root, 'absent-native'),
      envBaseline: {},
      preloadCua: false,
    });
    const client = new Client({
      name: 'diagnostics-development',
      version: '1',
    });
    const [clientSide, serverSide] = InMemoryTransport.createLinkedPair();
    const call = async (name: string, args: Record<string, unknown> = {}) =>
      CallToolResultSchema.parse(
        await client.callTool({ name, arguments: args }, CallToolResultSchema),
      );
    try {
      await runtime.server.connect(serverSide);
      await client.connect(clientSide);
      expect(
        (await client.listTools()).tools.find(
          (tool) => tool.name === 'io_diagnose',
        )?.annotations,
      ).toMatchObject({ readOnlyHint: true, destructiveHint: false });
      const empty = payload<DiagnosticBundle>(await call('io_diagnose'));
      expect(empty.coverage?.workers).toEqual({
        total: 0,
        incarnation: 'none',
      });
      expect(empty.coverage?.drain).toBe('observed');
      expect(empty.drain).toMatchObject({ active: null, retained: 0 });
      expect(empty.native.cleanupPending).toBe(0);
      // No native backend is wired here, so the native stages cannot produce:
      // they are unavailable, never an observed zero.
      expect(empty.timings.map((row) => row.stage)).not.toContain(
        'native-dispatch',
      );
      expect(empty.timings.map((row) => row.stage)).not.toContain('first-byte');
      expect(empty.coverage?.timingsUnavailable).toEqual(
        expect.arrayContaining([
          'launch',
          'cleanup',
          'native-dispatch',
          'first-byte',
        ]),
      );
      const session = payload<SessionDescriptor>(
        await call('session_open', {
          requestId: requestId(runtime.admission.retryTimestamp()),
          cwd: root,
        }),
      );
      await call('session_close', { session: session.handle });
      const beforeSession = runtime.registry.describe(session.sessionId);
      const beforeAdmission = runtime.admission.diagnostics();
      const beforeOutput = runtime.output.diagnosticSnapshot?.();
      const selectedReply = await call('io_diagnose', {
        session: session.handle,
      });
      const selected = payload<DiagnosticBundle>(selectedReply);
      expect(selected.sessions).toEqual([
        expect.objectContaining({
          sessionId: session.sessionId,
          generation: session.generation,
          state: 'closed',
        }),
      ]);
      expect(selected.capacity.dimensions).toContainEqual(
        expect.objectContaining({
          name: 'streams.perSession',
          scope: 'session',
          used: 0,
        }),
      );
      expect(selectedReply.structuredContent).toMatchObject({
        response: {
          session: { owner: { sessionId: session.sessionId }, state: 'closed' },
          serverTime: expect.any(String),
        },
      });
      expect(runtime.registry.describe(session.sessionId)).toEqual(
        beforeSession,
      );
      expect(runtime.admission.diagnostics()).toEqual(beforeAdmission);
      expect(runtime.output.diagnosticSnapshot?.()).toEqual(beforeOutput);
      expect(JSON.stringify(selected)).not.toContain(root);
      const globalTiming = payload<DiagnosticBundle>(
        await call('io_diagnose'),
      ).timings;
      expect(globalTiming).toContainEqual(
        expect.objectContaining({ stage: 'admission', samples: 1 }),
      );
      expect(
        payload<DiagnosticBundle>(await call('io_diagnose')).timings,
      ).toEqual(globalTiming);
      expect(
        (await call('io_diagnose', { session: 'malformed' })).structuredContent,
      ).toMatchObject({ ok: false, error: { code: 'ARGUMENT_INVALID' } });
    } finally {
      await client.close();
      await runtime.dispose();
      await runtime.server.close();
    }
  });

  it('I45 observes real evaluation failure and queue latency once through MCP', async () => {
    const root = fixture();
    const sentinel = 'diagnostic-private-fixture-value';
    const runtime = await createExperimentalNodeReplMcpServer(context(root), {
      stateDirectory: path.join(root, 'state'),
      nativeRoot: path.join(root, 'absent-native'),
      envBaseline: { DIAGNOSTIC_FIXTURE: sentinel },
      preloadCua: false,
    });
    const client = new Client({
      name: 'diagnostic-events-development',
      version: '1',
    });
    const [clientSide, serverSide] = InMemoryTransport.createLinkedPair();
    const call = async (name: string, args: Record<string, unknown> = {}) =>
      CallToolResultSchema.parse(
        await client.callTool({ name, arguments: args }, CallToolResultSchema),
      );
    try {
      await runtime.server.connect(serverSide);
      await client.connect(clientSide);
      const session = payload<SessionDescriptor>(
        await call('session_open', {
          requestId: requestId(runtime.admission.retryTimestamp()),
          cwd: root,
        }),
      );
      const other = payload<SessionDescriptor>(
        await call('session_open', {
          requestId: requestId(runtime.admission.retryTimestamp()),
          cwd: root,
        }),
      );
      const args = {
        session: session.handle,
        requestId: requestId(runtime.admission.retryTimestamp()),
        code: `await new Promise(resolve => setTimeout(resolve, 20)); nodeRepl.write(${JSON.stringify(sentinel)}); throw new Error(${JSON.stringify(sentinel)});`,
      };
      const failed = payload<JsResult>(await call('js', args));
      expect(failed.terminal).toBe('failed');
      const observed = payload<DiagnosticBundle>(
        await call('io_diagnose', { session: session.handle }),
      );
      expect(observed.recentErrors).toEqual([
        expect.objectContaining({
          code: 'INTERNAL',
          phase: 'running',
          requestId: args.requestId,
        }),
      ]);
      expect(observed.timings).toContainEqual(
        expect.objectContaining({ stage: 'queue', samples: 1 }),
      );
      expect(observed.coverage?.timingsUnavailable).not.toContain('queue');
      expect(JSON.stringify(observed)).not.toContain(sentinel);
      expect(JSON.stringify(observed)).not.toContain(root);
      const unrelated = payload<DiagnosticBundle>(
        await call('io_diagnose', { session: other.handle }),
      );
      expect(unrelated.recentErrors).toEqual([]);
      expect(
        unrelated.timings
          .filter((row) => row.stage === 'queue')
          .every((row) => row.samples === 0),
      ).toBe(true);
      const replay = payload<JsResult>(await call('js', args));
      expect(replay.executionId).toBe(failed.executionId);
      await call('io_lookup', { requestId: args.requestId });
      await call('session_close', { session: session.handle });
      const retained = payload<DiagnosticBundle>(
        await call('io_diagnose', { session: session.handle }),
      );
      expect(retained.recentErrors).toEqual(observed.recentErrors);
      expect(retained.timings).toEqual(observed.timings);
    } finally {
      await client.close();
      await runtime.dispose();
      await runtime.server.close();
    }
  });

  it('publishes session, evaluation and cancellation results from real tool replies', async () => {
    const root = fixture();
    const runtime = await createExperimentalNodeReplMcpServer(context(root), {
      stateDirectory: path.join(root, 'state'),
      preloadCua: false,
    });
    const client = new Client({ name: 'result-fields', version: '1' });
    const [clientSide, serverSide] = InMemoryTransport.createLinkedPair();
    const call = async (name: string, args: Record<string, unknown> = {}) =>
      CallToolResultSchema.parse(
        await client.callTool({ name, arguments: args }, CallToolResultSchema),
      );
    const iso = /^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d{3}Z$/;
    try {
      await runtime.server.connect(serverSide);
      await client.connect(clientSide);
      const capabilities = payload<CapabilitiesResult>(
        await call('io_capabilities'),
      );
      const session = payload<SessionDescriptor>(
        await call('session_open', {
          requestId: requestId(runtime.admission.retryTimestamp()),
          cwd: root,
        }),
      );
      expect(session.backend).toMatchObject({
        broker: { kind: 'typescript' },
        kernel: { kind: 'node-persistent', nodeVersion: process.version },
        native: { kind: 'node-reference', cleanupScope: null },
      });
      expect(session.capabilities).toEqual(capabilities.capabilities);
      expect(session.createdAt).toMatch(iso);
      expect(Date.parse(session.createdAt)).toBeLessThanOrEqual(Date.now());

      const image = [0x89, 0x50, 0x4e, 0x47, 0x0d, 0x0a, 0x1a, 0x0a];
      const evaluated = payload<JsResult>(
        await call('js', {
          session: session.handle,
          requestId: requestId(runtime.admission.retryTimestamp()),
          code: `await nodeRepl.emitImage(new Uint8Array(${JSON.stringify(image)}));
nodeRepl.write('value:' + (1 + 1));`,
        }),
      );
      expect(evaluated).toMatchObject({ terminal: 'succeeded' });
      expect(evaluated.images).toEqual([
        { mimeType: 'image/png', data: expect.any(String) },
      ]);
      expect(evaluated.stdoutBytes).toBeGreaterThan(0);
      // The composer emits these two unconditionally: no evaluation path can
      // attach an artifact or stderr bytes yet.
      expect(evaluated.artifacts).toEqual([]);
      expect(evaluated.stderrBytes).toBe(0);
      expect(evaluated.operations).toEqual([]);
      // A managed operation needs a real native artifact. This server runs from
      // source, where no artifact is provisioned, and api.md names that class
      // BACKEND_UNAVAILABLE ('no native backend can serve this host or
      // architecture'); CAP-06.1 requires it instead of a generic capability
      // refusal, and the message names the missing artifact.
      expect(
        (
          await call('io_run', {
            session: session.handle,
            requestId: requestId(runtime.admission.retryTimestamp()),
            spec: {
              kind: 'spawn',
              program: process.execPath,
              args: ['-e', '0'],
              mode: 'bytes',
            },
          })
        ).structuredContent,
      ).toMatchObject({
        ok: false,
        error: { code: 'BACKEND_UNAVAILABLE', phase: 'launch' },
      });

      const cancelled = payload<JsCancelResult>(
        await call('js_cancel', {
          session: session.handle,
          requestId: evaluated.requestId,
        }),
      );
      expect(cancelled).toEqual({
        requestId: evaluated.requestId,
        executionId: evaluated.executionId,
        withdrawn: false,
        kernelReplaced: false,
        generation: session.generation,
        affectedOperations: [],
      });
      await call('session_close', { session: session.handle });
    } finally {
      await client.close();
      await runtime.dispose();
      await runtime.server.close();
    }
  });

  it('splits captured text into disjoint stdout and stderr byte counts', async () => {
    const root = fixture();
    const runtime = await createExperimentalNodeReplMcpServer(context(root), {
      stateDirectory: path.join(root, 'state'),
      preloadCua: false,
    });
    const client = new Client({ name: 'byte-split', version: '1' });
    const [clientSide, serverSide] = InMemoryTransport.createLinkedPair();
    const call = async (name: string, args: Record<string, unknown> = {}) =>
      CallToolResultSchema.parse(
        await client.callTool({ name, arguments: args }, CallToolResultSchema),
      );
    try {
      await runtime.server.connect(serverSide);
      await client.connect(clientSide);
      const session = payload<SessionDescriptor>(
        await call('session_open', {
          requestId: requestId(runtime.admission.retryTimestamp()),
          cwd: root,
        }),
      );
      const cellId = requestId(runtime.admission.retryTimestamp());
      const evaluated = payload<JsResult>(
        await call('js', {
          session: session.handle,
          requestId: cellId,
          code: `nodeRepl.write('out');
console.log('log');
console.error('err');
console.warn('warn');`,
        }),
      );
      expect(evaluated).toMatchObject({ terminal: 'succeeded' });
      expect(evaluated.stdoutBytes).toBe(6);
      expect(evaluated.stderrBytes).toBe(7);
      const status = payload<JsStatus>(
        await call('js_status', {
          session: session.handle,
          requestId: cellId,
        }),
      );
      expect(status.outputByteCount).toBe(
        evaluated.stdoutBytes + evaluated.stderrBytes,
      );
    } finally {
      await client.close();
      await runtime.dispose();
      await runtime.server.close();
    }
  });

  it('reports an overflowing exact offset as STREAM_OFFSET_OVERFLOW before any lookup', async () => {
    const root = fixture();
    const runtime = await createExperimentalNodeReplMcpServer(context(root), {
      stateDirectory: path.join(root, 'state'),
      preloadCua: false,
    });
    const client = new Client({ name: 'offset-overflow', version: '1' });
    const [clientSide, serverSide] = InMemoryTransport.createLinkedPair();
    const call = async (name: string, args: Record<string, unknown> = {}) =>
      CallToolResultSchema.parse(
        await client.callTool({ name, arguments: args }, CallToolResultSchema),
      );
    try {
      await runtime.server.connect(serverSide);
      await client.connect(clientSide);
      const reply = await call('io_read', {
        session: 's-00000000-0000-0000-0000-000000000000.1',
        selector: {
          operation: 'op.missing',
          streamNumber: 1,
          direction: 'out',
        },
        cursor: '9007199254740992',
        maxBytes: 16,
        decoder: 'utf-8',
      });
      expect(reply.structuredContent).toMatchObject({
        ok: false,
        error: {
          code: 'STREAM_OFFSET_OVERFLOW',
          dimension: 'cursor',
          retryable: false,
        },
      });
      // A malformed offset still keeps the structural error.
      expect(
        (
          await call('io_read', {
            session: 's-00000000-0000-0000-0000-000000000000.1',
            selector: {
              operation: 'op.missing',
              streamNumber: 1,
              direction: 'out',
            },
            cursor: 'not-a-number',
            maxBytes: 16,
            decoder: 'utf-8',
          })
        ).structuredContent,
      ).toMatchObject({ ok: false, error: { code: 'ARGUMENT_INVALID' } });
    } finally {
      await client.close();
      await runtime.dispose();
      await runtime.server.close();
    }
  });

  it('runs persistent JS with real recovery, module roots, environment snapshots and SDK error clocks', async () => {
    const root = fixture();
    const moduleDir = path.join(root, 'vendor', 'node_modules', 'probe-module');
    fs.mkdirSync(moduleDir, { recursive: true });
    fs.writeFileSync(
      path.join(moduleDir, 'package.json'),
      JSON.stringify({
        name: 'probe-module',
        type: 'module',
        exports: './index.js',
      }),
    );
    fs.writeFileSync(
      path.join(moduleDir, 'index.js'),
      'export const answer = 42; export const environment = process.env.NODE_REPL_FIXTURE;',
    );
    const env = { ...process.env, NODE_REPL_FIXTURE: 'captured' };
    const options = {
      stateDirectory: path.join(root, 'state'),
      envBaseline: env,
      preloadCua: false,
    };
    const runtime = await createExperimentalNodeReplMcpServer(
      context(root),
      options,
    );
    env.NODE_REPL_FIXTURE = 'changed-after-creation';
    const client = new Client({ name: 'development-probe', version: '1' });
    const [clientSide, serverSide] = InMemoryTransport.createLinkedPair();
    const replies: JSONRPCMessage[] = [];
    const send = serverSide.send.bind(serverSide);
    serverSide.send = async (message, extra) => {
      replies.push(message);
      await send(message, extra);
    };
    const call = async (name: string, args: Record<string, unknown> = {}) =>
      CallToolResultSchema.parse(
        await client.callTool({ name, arguments: args }, CallToolResultSchema),
      );
    let firstCapabilities: CapabilitiesResult | undefined;
    let openId = '';
    try {
      await runtime.server.connect(serverSide);
      await client.connect(clientSide);
      const tools = await client.listTools();
      expect(tools.tools.map((tool) => tool.name)).toContain('io_lookup');
      const capabilityReply = await call('io_capabilities');
      firstCapabilities = payload<CapabilitiesResult>(capabilityReply);
      expect(firstCapabilities.backend.native).toMatchObject({
        kind: 'node-reference',
        cleanupScope: null,
      });
      expect(
        firstCapabilities.capabilities.features['io.process.pipeline']
          .supported,
      ).toBe(false);
      expect(
        firstCapabilities.capabilities.features['js.session'].supported,
      ).toBe(true);
      expect(
        firstCapabilities.capabilities.features['io.cleanup.job'].supported,
      ).toBe(false);
      expect(firstCapabilities.serverTime).toBe(
        (capabilityReply.structuredContent as ToolResult<unknown>).response
          .serverTime,
      );
      for (const result of [
        await call('js', {}),
        await call('tool-that-does-not-exist'),
      ]) {
        expect(result).toMatchObject({
          isError: true,
          structuredContent: {
            ok: false,
            response: { serverTime: expect.any(String) },
          },
        });
        expect(
          result.content.some(
            (block) => block.type === 'text' && block.text.startsWith('Time: '),
          ),
        ).toBe(true);
      }
      await expect(
        client.request(
          { method: 'method-that-does-not-exist' },
          CallToolResultSchema,
        ),
      ).rejects.toMatchObject({
        code: -32601,
        data: { response: { serverTime: expect.any(String) } },
      });
      openId = requestId(firstCapabilities.retryTimestamp);
      const session = payload<SessionDescriptor>(
        await call('session_open', { requestId: openId, cwd: root }),
      );
      const handle = session.handle;
      expect(handle).toEqual(expect.any(String));
      const cellId = requestId(runtime.admission.retryTimestamp());
      const args = {
        session: handle,
        requestId: cellId,
        code: "const probe = await import('probe-module'); let count = 1; nodeRepl.write(probe.answer + ':' + probe.environment + ':' + count);",
      };
      const first = payload<JsResult>(await call('js', args));
      expect(first).toMatchObject({ terminal: 'succeeded' });
      expect(first.text).toContain('42:captured:1');
      const retry = payload<JsResult>(await call('js', args));
      expect(retry.executionId).toBe(first.executionId);
      const next = payload<JsResult>(
        await call('js', {
          session: handle,
          requestId: requestId(runtime.admission.retryTimestamp()),
          code: 'count += 1; nodeRepl.write(count);',
        }),
      );
      expect(next.text).toContain('2');
      expect(
        payload<LookupResult>(await call('io_lookup', { requestId: cellId })),
      ).toMatchObject({
        lookupKind: 'evaluation',
        evaluation: { terminal: 'succeeded' },
      });
      expect(
        payload<LookupResult>(
          await call('io_lookup', {
            requestId: requestId(runtime.admission.retryTimestamp()),
          }),
        ),
      ).toMatchObject({ lookupKind: 'unknown-or-expired' });
      const pendingLookup = {
        code: 'INTERNAL',
        phase: 'admission',
        message: 'admission commit is still pending',
        retryable: true,
        certainty: 'uncertain',
        nextStep: 'retry lookup after the admission settles',
      };
      const lookup = vi
        .spyOn(runtime.admission, 'lookup')
        .mockRejectedValueOnce(pendingLookup);
      try {
        const pendingReply = await call('io_lookup', {
          requestId: requestId(runtime.admission.retryTimestamp()),
        });
        expect(pendingReply).toMatchObject({
          isError: true,
          structuredContent: { ok: false, error: pendingLookup },
        });
      } finally {
        lookup.mockRestore();
      }
      const reset = payload<{ session: SessionDescriptor }>(
        await call('js_reset', { session: handle }),
      );
      expect(reset.session.handle).toEqual(expect.any(String));
      expect(reset.session.handle).not.toBe(handle);
      const stale = await call('js', {
        session: handle,
        requestId: requestId(runtime.admission.retryTimestamp()),
        code: 'nodeRepl.write("stale");',
      });
      expect(stale.structuredContent).toMatchObject({
        ok: false,
        error: { code: 'SESSION_GENERATION_STALE' },
      });
      const resumed = payload<SessionDescriptor>(
        await call('session_resume', { session: handle }),
      );
      expect(resumed.handle).toBe(reset.session.handle);
      const listed = payload<{ sessions: SessionDescriptor[] }>(
        await call('session_list', {}),
      );
      expect(
        listed.sessions.find((value) => value.sessionId === session.sessionId)
          ?.handle,
      ).toBe(resumed.handle);
      const afterReset = payload<JsResult>(
        await call('js', {
          session: resumed.handle,
          requestId: requestId(runtime.admission.retryTimestamp()),
          code: 'nodeRepl.write("fresh-handle");',
        }),
      );
      expect(afterReset.text).toContain('fresh-handle');
      for (const reply of replies) {
        if ('result' in reply)
          expect(reply.result['_meta']).toMatchObject({
            response: { serverTime: expect.any(String) },
          });
      }
    } finally {
      await runtime.dispose();
      await client.close();
      await runtime.server.close();
    }
    const restarted = await createExperimentalNodeReplMcpServer(
      context(root),
      options,
    );
    try {
      expect(restarted.admission.installationId).toBe(
        firstCapabilities?.hostId,
      );
      const record = await restarted.admission.lookup(openId);
      expect(record?.lookup).toMatchObject({
        lookupKind: 'session',
        session: { state: 'closed' },
      });
      const [clientTransport, serverTransport] =
        InMemoryTransport.createLinkedPair();
      const again = new Client({ name: 'restart-probe', version: '1' });
      await restarted.server.connect(serverTransport);
      await again.connect(clientTransport);
      const current = payload<CapabilitiesResult>(
        await again.callTool(
          { name: 'io_capabilities', arguments: {} },
          CallToolResultSchema,
        ),
      );
      expect(current.brokerInstance).not.toBe(
        firstCapabilities?.brokerInstance,
      );
      await again.close();
    } finally {
      await restarted.dispose();
      await restarted.server.close();
    }
  });

  it('rejects inexact capacity before opening state and resolves per-user paths dynamically', async () => {
    const root = fixture();
    const stateDirectory = path.join(root, 'state');
    const limits = createDefaultLimits();
    limits.sessions.maxAdmitted = Number.MAX_SAFE_INTEGER;
    await expect(
      createExperimentalNodeReplMcpServer(context(root), {
        stateDirectory,
        limits,
      }),
    ).rejects.toThrow('exact non-negative');
    expect(fs.existsSync(stateDirectory)).toBe(false);
    expect(
      resolveExperimentalStateDirectory({ NODE_REPL_IO_STATE_DIR: root }),
    ).toBe(root);
    expect(resolveExperimentalStateDirectory({}, root, 'darwin')).toBe(
      path.join(root, 'Library', 'Application Support', 'node-repl-io'),
    );
    expect(resolveExperimentalStateDirectory({}, root, 'linux')).toBe(
      path.join(root, '.local', 'state', 'node-repl-io'),
    );
    expect(resolveExperimentalStateDirectory({}, root, 'win32')).toBe(
      path.join(root, 'AppData', 'Local', 'node-repl-io'),
    );
  });

  it('serves newline JSON-RPC over stdio and releases durable state on stdin close', async () => {
    const root = fixture();
    const stateDirectory = path.join(root, 'state');
    const child = spawn(
      process.execPath,
      [
        '--import',
        'tsx',
        fileURLToPath(new URL('./experimental.ts', import.meta.url)),
      ],
      {
        cwd: path.resolve(fileURLToPath(new URL('..', import.meta.url))),
        env: {
          ...process.env,
          NODE_REPL_IO_STATE_DIR: stateDirectory,
          NODE_REPL_CWD: root,
        },
        stdio: ['pipe', 'pipe', 'pipe'],
        windowsHide: true,
      },
    );
    const exited = new Promise<{ code: number | null; signal: string | null }>(
      (resolve, reject) => {
        child.once('error', reject);
        child.once('exit', (code, signal) => resolve({ code, signal }));
      },
    );
    const pending = new Map<
      number,
      {
        resolve: (message: Record<string, unknown>) => void;
        reject: (error: Error) => void;
      }
    >();
    let output = '';
    let diagnostic = '';
    child.stderr.on('data', (chunk: Buffer) => {
      diagnostic += chunk.toString();
    });
    child.stdout.on('data', (chunk: Buffer) => {
      output += chunk.toString();
      let newline: number;
      while ((newline = output.indexOf('\n')) !== -1) {
        const line = output.slice(0, newline);
        output = output.slice(newline + 1);
        try {
          const message = JSON.parse(line) as Record<string, unknown>;
          if (typeof message['id'] === 'number')
            pending.get(message['id'])?.resolve(message);
        } catch {
          for (const waiter of pending.values())
            waiter.reject(new Error('Non-protocol stdout.'));
        }
      }
    });
    let nextId = 0;
    const request = (method: string, params: unknown) => {
      const id = ++nextId;
      return new Promise<Record<string, unknown>>((resolve, reject) => {
        const timer = setTimeout(() => {
          pending.delete(id);
          reject(new Error(`Stdio request timed out: ${diagnostic}`));
        }, 20_000);
        pending.set(id, {
          resolve: (message) => {
            clearTimeout(timer);
            pending.delete(id);
            resolve(message);
          },
          reject: (error) => {
            clearTimeout(timer);
            pending.delete(id);
            reject(error);
          },
        });
        child.stdin.write(
          `${JSON.stringify({ jsonrpc: '2.0', id, method, params })}\n`,
        );
      });
    };
    let exitTimer: ReturnType<typeof setTimeout> | undefined;
    try {
      expect(
        await request('initialize', {
          protocolVersion: '2025-11-25',
          capabilities: {},
          clientInfo: { name: 'stdio-probe', version: '1' },
        }),
      ).toMatchObject({
        result: { _meta: { response: { serverTime: expect.any(String) } } },
      });
      child.stdin.write(
        `${JSON.stringify({ jsonrpc: '2.0', method: 'notifications/initialized' })}\n`,
      );
      expect(
        await request('tools/call', { name: 'io_capabilities', arguments: {} }),
      ).toMatchObject({ result: { structuredContent: { ok: true } } });
      expect(
        await request('tools/call', { name: 'js', arguments: {} }),
      ).toMatchObject({
        result: { isError: true, structuredContent: { ok: false } },
      });
      child.stdin.end();
      const ended = await Promise.race([
        exited,
        new Promise<never>((_resolve, reject) => {
          exitTimer = setTimeout(
            () => reject(new Error(`Stdio shutdown timed out: ${diagnostic}`)),
            10_000,
          );
        }),
      ]);
      expect(ended).toEqual({ code: 0, signal: null });
      const reopened = await createExperimentalNodeReplMcpServer(
        context(root),
        { stateDirectory, preloadCua: false },
      );
      await reopened.dispose();
    } finally {
      if (exitTimer) clearTimeout(exitTimer);
      for (const waiter of pending.values())
        waiter.reject(new Error('Probe finished.'));
      if (child.exitCode === null && child.signalCode === null) child.kill();
      await exited;
    }
  });

  it('projects the current owner expiry on a durable io_lookup operation result', async () => {
    const root = fixture();
    const runtime = await createExperimentalNodeReplMcpServer(context(root), {
      stateDirectory: path.join(root, 'state'),
      preloadCua: false,
    });
    const client = new Client({ name: 'lookup-owner-expiry', version: '1' });
    const [a, b] = InMemoryTransport.createLinkedPair();
    const call = async (name: string, args: Record<string, unknown> = {}) =>
      CallToolResultSchema.parse(
        await client.callTool({ name, arguments: args }, CallToolResultSchema),
      );
    const stored = (overrides: Partial<OperationStatus['owner']> = {}) => {
      const operation = {
        version: 3,
        owner: overrides,
        workerIncarnation: null,
        operationId: 'op.retained',
        requestId: requestId(runtime.admission.retryTimestamp()),
        lifetime: 'session',
        state: 'succeeded',
        terminal: 'succeeded',
        terminalCause: { kind: 'completed' },
        secondaryErrors: [],
        cleanupComplete: true,
        cleanupScope: null,
        cleanupCertainty: 'proved',
        outputComplete: true,
        streams: [],
        stages: [],
        startedAt: null,
        deadlineAt: null,
        expiresAt: '2000-01-01T00:00:00.000Z',
        heartbeatAt: null,
        retainedRange: null,
        artifacts: [],
        nativeError: null,
      } as unknown as OperationStatus;
      const record: AdmissionRecord = {
        requestId: operation.requestId,
        kind: 'operation',
        canonicalHash: 'hash',
        owner: operation.owner,
        workerIncarnation: null,
        configVersion: 1,
        lookup: { lookupKind: 'operation', operation },
        reservations: {},
        version: 1,
        phase: 'terminal',
        requestIdTimestamp: 1_000,
        admittedAt: 1_000,
        lifecycleResolvedAt: 1_000,
        reservationsReleased: true,
      };
      return { operation, record };
    };
    try {
      await runtime.server.connect(b);
      await client.connect(a);
      const session = payload<SessionDescriptor>(
        await call('session_open', {
          requestId: requestId(runtime.admission.retryTimestamp()),
          cwd: root,
        }),
      );
      const current = runtime.registry.describe(session.handle);
      if (current === null) throw new Error('session descriptor missing');
      const owner = {
        hostId: current.hostId,
        brokerInstance: current.brokerInstance,
        sessionId: current.sessionId,
        generation: current.generation,
      };
      const lookup = vi.spyOn(runtime.admission, 'lookup');
      const lookupOperation = async (record: AdmissionRecord) => {
        lookup.mockResolvedValue(record);
        return payload<LookupResult>(
          await call('io_lookup', { requestId: record.requestId }),
        );
      };

      const firstRecord = stored(owner);
      const first = await lookupOperation(firstRecord.record);
      expect(first).toMatchObject({ lookupKind: 'operation' });
      if (first.lookupKind !== 'operation') return;
      expect(first.operation.expiresAt).toBe(current.expiresAt);
      expect(first.operation.expiresAt).not.toBe('2000-01-01T00:00:00.000Z');
      expect(firstRecord.operation.expiresAt).toBe('2000-01-01T00:00:00.000Z');

      const unknown = await lookupOperation(
        stored({
          ...owner,
          sessionId: 's-11111111-1111-1111-1111-111111111111',
        }).record,
      );
      expect(unknown.lookupKind).toBe('operation');
      if (unknown.lookupKind === 'operation')
        expect(unknown.operation.expiresAt).toBeNull();

      const foreign = await lookupOperation(
        stored({ ...owner, hostId: 'other-host' }).record,
      );
      expect(foreign.lookupKind).toBe('operation');
      if (foreign.lookupKind === 'operation')
        expect(foreign.operation.expiresAt).toBeNull();

      const stale = await lookupOperation(
        stored({ ...owner, generation: owner.generation + 1 }).record,
      );
      expect(stale.lookupKind).toBe('operation');
      if (stale.lookupKind === 'operation')
        expect(stale.operation.expiresAt).toBeNull();

      await call('session_close', { session: session.handle });
      const closed = await lookupOperation(firstRecord.record);
      expect(closed.lookupKind).toBe('operation');
      if (closed.lookupKind === 'operation')
        expect(closed.operation.expiresAt).toBeNull();
      lookup.mockRestore();
    } finally {
      await client.close();
      await runtime.dispose();
      await runtime.server.close();
    }
  });

  it('rejects malformed js request structure before resolving the session handle', async () => {
    const root = fixture();
    const runtime = await createExperimentalNodeReplMcpServer(context(root), {
      stateDirectory: path.join(root, 'state'),
      preloadCua: false,
    });
    const client = new Client({ name: 'js-structure-first', version: '1' });
    const [a, b] = InMemoryTransport.createLinkedPair();
    const call = async (name: string, args: Record<string, unknown> = {}) =>
      CallToolResultSchema.parse(
        await client.callTool({ name, arguments: args }, CallToolResultSchema),
      );
    const errorOf = (value: unknown) => {
      const parsed = CallToolResultSchema.parse(value);
      const envelope = parsed.structuredContent as
        | ToolResult<unknown>
        | undefined;
      expect(envelope?.ok).toBe(false);
      return envelope !== undefined && !envelope.ok ? envelope.error : null;
    };
    try {
      await runtime.server.connect(b);
      await client.connect(a);
      const session = payload<SessionDescriptor>(
        await call('session_open', {
          requestId: requestId(runtime.admission.retryTimestamp()),
          cwd: root,
        }),
      );
      const current = runtime.registry.describe(session.handle);
      if (current === null) throw new Error('session descriptor missing');
      const identity = {
        hostId: current.hostId,
        brokerInstance: current.brokerInstance,
      };
      const unknown = sessionHandle(
        's-11111111-1111-1111-1111-111111111111',
        current.generation,
        identity,
      );
      const foreign = sessionHandle(current.sessionId, current.generation, {
        hostId: 'other-host',
        brokerInstance: current.brokerInstance,
      });
      const admit = vi.spyOn(runtime.admission, 'admitOrResolve');
      const malformedRequest = {
        requestId: 'not-a-canonical-request-id',
        code: 'nodeRepl.write(1);',
      };
      expect(
        errorOf(await call('js', { session: unknown, ...malformedRequest })),
      ).toMatchObject({
        code: 'ARGUMENT_INVALID',
        phase: 'admission',
        message: 'requestId must be a UUIDv7 or r1.<ms>.<32 hex> envelope.',
      });
      expect(
        errorOf(await call('js', { session: foreign, ...malformedRequest })),
      ).toMatchObject({
        code: 'ARGUMENT_INVALID',
        phase: 'admission',
        message: 'requestId must be a UUIDv7 or r1.<ms>.<32 hex> envelope.',
      });
      const overlong = 'x'.repeat(createDefaultLimits().js.sourceMaxChars + 1);
      expect(
        errorOf(
          await call('js', {
            session: unknown,
            requestId: requestId(runtime.admission.retryTimestamp()),
            code: overlong,
          }),
        ),
      ).toMatchObject({
        code: 'ARGUMENT_TOO_LONG',
        phase: 'admission',
        dimension: 'js.sourceMaxChars',
      });
      expect(admit).not.toHaveBeenCalled();
      admit.mockRestore();
    } finally {
      await client.close();
      await runtime.dispose();
      await runtime.server.close();
    }
  });

  it('publishes real kernel RSS and cumulative CPU through session_list and clears them on reset', async () => {
    const root = fixture();
    const runtime = await createExperimentalNodeReplMcpServer(context(root), {
      stateDirectory: path.join(root, 'state'),
      preloadCua: false,
    });
    const client = new Client({ name: 'kernel-usage', version: '1' });
    const [a, b] = InMemoryTransport.createLinkedPair();
    const call = async (name: string, args: Record<string, unknown> = {}) =>
      CallToolResultSchema.parse(
        await client.callTool({ name, arguments: args }, CallToolResultSchema),
      );
    const listed = async (sessionId: string) => {
      const page = payload<{ sessions: SessionDescriptor[] }>(
        await call('session_list'),
      );
      const found = page.sessions.find((s) => s.sessionId === sessionId);
      if (found === undefined) throw new Error('session not listed');
      return found;
    };
    const empty = { rssBytes: null, cpuMs: null, openHandles: null };
    try {
      await runtime.server.connect(b);
      await client.connect(a);
      const session = payload<SessionDescriptor>(
        await call('session_open', {
          requestId: requestId(runtime.admission.retryTimestamp()),
          cwd: root,
        }),
      );
      expect(session.usage).toEqual(empty);
      expect((await listed(session.sessionId)).usage).toEqual(empty);

      const ran = payload<JsResult>(
        await call('js', {
          session: session.handle,
          requestId: requestId(runtime.admission.retryTimestamp()),
          code: 'nodeRepl.write(String(1 + 1));',
        }),
      );
      expect(ran).toMatchObject({ terminal: 'succeeded' });
      const observed = (await listed(session.sessionId)).usage;
      expect(Number.isSafeInteger(observed.rssBytes)).toBe(true);
      expect(observed.rssBytes).toBeGreaterThan(0);
      expect(Number.isSafeInteger(observed.cpuMs)).toBe(true);
      expect(observed.cpuMs).toBeGreaterThanOrEqual(0);
      expect(observed.openHandles).toBeNull();
      // A read is a cached observation, never a fresh sample.
      expect((await listed(session.sessionId)).usage).toEqual(observed);
      const processId = (await listed(session.sessionId)).backend.kernel
        .processId;
      if (processId === undefined) throw new Error('missing kernel process id');
      expect(Number.isSafeInteger(processId)).toBe(true);
      expect(processId).toBeGreaterThan(0);
      expect(processId).not.toBe(process.pid);
      const page = payload<{ sessions: SessionDescriptor[] }>(
        await call('session_list'),
      );
      expect(page.sessions.map((entry) => entry.sessionId)).toContain(
        session.sessionId,
      );

      const reset = payload<{ session: SessionDescriptor }>(
        await call('js_reset', { session: session.handle }),
      );
      expect(reset.session.generation).toBeGreaterThan(session.generation);
      expect(reset.session.usage).toEqual(empty);
      expect((await listed(session.sessionId)).usage).toEqual(empty);
      const closed = payload<SessionCloseResult>(
        await call('session_close', { session: reset.session.handle }),
      );
      expect(closed.sessionId).toBe(session.sessionId);
      expect(closed.closedAt).toMatch(
        /^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d{3}Z$/,
      );
      expect(closed.cancelledOperations).toEqual([]);
      expect(closed.artifacts).toEqual([]);
      expect(closed.cleanup.scope).toBeNull();
    } finally {
      await client.close();
      await runtime.dispose();
      await runtime.server.close();
    }
  });

  it('publishes ungated js_status fields for a running evaluation', async () => {
    const root = fixture();
    const runtime = await createExperimentalNodeReplMcpServer(context(root), {
      stateDirectory: path.join(root, 'state'),
      preloadCua: false,
    });
    const client = new Client({ name: 'js-status-fields', version: '1' });
    const [a, b] = InMemoryTransport.createLinkedPair();
    const call = async (name: string, args: Record<string, unknown> = {}) =>
      CallToolResultSchema.parse(
        await client.callTool({ name, arguments: args }, CallToolResultSchema),
      );
    let pending: Promise<JsResult> | undefined;
    try {
      await runtime.server.connect(b);
      await client.connect(a);
      const session = payload<SessionDescriptor>(
        await call('session_open', {
          requestId: requestId(runtime.admission.retryTimestamp()),
          cwd: root,
        }),
      );
      const runningId = requestId(runtime.admission.retryTimestamp());
      pending = call('js', {
        session: session.handle,
        requestId: runningId,
        code: 'await new Promise(resolve => setTimeout(resolve, 400)); nodeRepl.write("finished");',
      }).then((reply) => payload<JsResult>(reply));
      let status: JsStatus | undefined;
      for (let attempt = 0; attempt < 300; attempt += 1) {
        const reply = await call('js_status', {
          session: session.handle,
          requestId: runningId,
        });
        const envelope = reply.structuredContent as
          | ToolResult<JsStatus>
          | undefined;
        if (envelope?.ok) status = envelope.result;
        if (status?.phase === 'running') break;
        await new Promise((resolve) => setTimeout(resolve, 10));
      }
      if (status?.phase !== 'running') {
        throw new Error('no running js_status snapshot');
      }
      expect(status.executionId).toEqual(expect.any(String));
      expect(status.queuePosition).toBeNull();
      expect(status.startedAt).toMatch(
        /^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d{3}Z$/,
      );
      expect(status.terminal).toBeNull();
      expect(Number.isSafeInteger(status.outputByteCount)).toBe(true);
      expect(status.outputByteCount).toBeGreaterThanOrEqual(0);
      expect(status.artifacts).toEqual([]);

      const finished = await pending;
      expect(finished).toMatchObject({ terminal: 'succeeded' });
    } finally {
      await pending?.catch(() => undefined);
      await client.close();
      await runtime.dispose();
      await runtime.server.close();
    }
  }, 30_000);
});

describe('I53 desktop lease', () => {
  it('gates CUA actions through the lease and reports only the lease capability', async () => {
    const root = fixture();
    const runtime = await createExperimentalNodeReplMcpServer(context(root), {
      stateDirectory: path.join(root, 'state'),
      nativeRoot: path.join(root, 'absent-native'),
      envBaseline: {},
      preloadCua: true,
    });
    const client = new Client({ name: 'desktop-lease', version: '1' });
    const [clientSide, serverSide] = InMemoryTransport.createLinkedPair();
    await runtime.server.connect(serverSide);
    await client.connect(clientSide);
    const call = async (name: string, args: Record<string, unknown> = {}) =>
      CallToolResultSchema.parse(
        await client.callTool({ name, arguments: args }, CallToolResultSchema),
      );
    try {
      const capabilities = payload<CapabilitiesResult>(
        await call('io_capabilities'),
      );
      expect(
        capabilities.capabilities.features['io.desktop.lease'].supported,
      ).toBe(true);
      // This server is created without a native root, so the capability may not
      // claim the cross-process lock it cannot load.
      const leaseDetail =
        capabilities.capabilities.features['io.desktop.lease'].detail ?? '';
      expect(leaseDetail).toContain('no per-login lock');
      expect(leaseDetail).not.toContain('Cross-process');
      // Computer Use is preloaded, so every desktop function is admitted through
      // the lease, but none has been tested on this host: each is reported
      // unsupported, with the lease gate named and the missing host test stated.
      for (const name of [
        'io.desktop.browser',
        'io.desktop.apps',
        'io.desktop.accessibility',
        'io.desktop.screenshot',
        'io.desktop.input',
      ] as const) {
        const feature = capabilities.capabilities.features[name];
        expect(feature).toMatchObject({
          supported: false,
          reason: 'not-implemented',
        });
        const detail = feature.detail ?? '';
        expect(detail).toContain('admitted through the desktop lease');
        expect(detail).toContain(
          'No test of this function has run on this host',
        );
      }

      const opened = payload<SessionDescriptor>(
        await call('session_open', {
          requestId: requestId(Date.now()),
          cwd: root,
        }),
      );
      const initial = payload<{ state: string; epoch: string }>(
        await call('desktop_status', { session: opened.handle }),
      );
      expect(initial.state).toBe('free');

      const leaseRequest = requestId(Date.now());
      const ran = payload<JsResult>(
        await call('js', {
          session: opened.handle,
          requestId: leaseRequest,
          code: `const probe = async (run) => { try { await run(); return 'ran'; } catch (error) { return error.code + ':' + String(error.capability ?? ''); } };
const refusal = await probe(() => cua.desktop.click({ x: 1, y: 1 }));
const lease = await nodeRepl.desktop.acquire({ requestId: ${JSON.stringify(leaseRequest)} });
const admitted = {
  apps: await probe(() => cua.getApp('__reclassify_missing_app__')),
  accessibility: await probe(() => cua.getState({ emit: false })),
  screenshot: await probe(() => cua.desktop.getScreenshot({ emit: false })),
  input: await probe(() => cua.desktop.click({})),
};
const bypass = await import('@qwen-code/cua-sdk/computer-use').then(() => 'reached', () => 'denied');
nodeRepl.write('RESULT ' + JSON.stringify({ refusal, admitted, bypass, leaseId: lease.leaseId }));`,
        }),
      );
      // The CUA documentation is emitted on first load without a trailing
      // newline, so the marker can share a line with it.
      const resultText = /RESULT (\{[^\n]*\})/.exec(ran.text)?.[1];
      expect(resultText).toBeDefined();
      const result = JSON.parse(String(resultText)) as {
        refusal: string;
        admitted: Record<string, string>;
        bypass: string;
        leaseId: string;
      };
      expect(result.refusal).toBe('CAPABILITY_UNAVAILABLE:io.desktop.lease');
      // Each facade call passes the capability gate: the probe is admitted and
      // reaches the driver, so it can only fail on its own arguments or state.
      for (const name of [
        'apps',
        'accessibility',
        'screenshot',
        'input',
      ] as const)
        expect(result.admitted[name]).not.toBe(
          `CAPABILITY_UNAVAILABLE:io.desktop.${name}`,
        );
      expect(result.bypass).toBe('denied');

      const held = payload<{
        state: string;
        holder: { leaseId: string; owner: { sessionId: string } };
        inFlightActions: number;
      }>(await call('desktop_status', { session: opened.handle }));
      expect(held.state).toBe('held');
      expect(held.inFlightActions).toBe(0);
      expect(held.holder.leaseId).toBe(result.leaseId);
      expect(held.holder.owner.sessionId).toBe(opened.sessionId);

      const released = payload<{ quiesced: boolean }>(
        await call('desktop_release', {
          session: opened.handle,
          leaseId: result.leaseId,
        }),
      );
      expect(released.quiesced).toBe(true);

      const acquired = payload<{
        leaseId: string;
        epoch: string;
        expiresAt: string;
      }>(
        await call('desktop_acquire', {
          session: opened.handle,
          requestId: requestId(Date.now()),
        }),
      );
      const toolHeld = payload<{ holder: { owner: { sessionId: string } } }>(
        await call('desktop_status', { session: opened.handle }),
      );
      expect(toolHeld.holder.owner.sessionId).toBe(opened.sessionId);

      const renewed = payload<{ leaseId: string; expiresAt: string }>(
        await call('desktop_renew', {
          session: opened.handle,
          leaseId: acquired.leaseId,
        }),
      );
      expect(renewed.leaseId).toBe(acquired.leaseId);
      expect(Date.parse(renewed.expiresAt)).toBeGreaterThanOrEqual(
        Date.parse(acquired.expiresAt),
      );
      const capped = payload<{ expiresAt: string }>(
        await call('desktop_renew', {
          session: opened.handle,
          leaseId: acquired.leaseId,
          aheadMs: 120_000,
        }),
      );
      expect(Date.parse(capped.expiresAt) - Date.now()).toBeGreaterThan(60_000);
      expect(Date.parse(capped.expiresAt) - Date.now()).toBeLessThanOrEqual(
        121_000,
      );

      const target = payload<SessionDescriptor>(
        await call('session_open', {
          requestId: requestId(Date.now()),
          cwd: root,
        }),
      );
      const handed = payload<{
        leaseId: string;
        epoch: string;
        owner: { sessionId: string };
      }>(
        await call('desktop_handoff', {
          session: opened.handle,
          leaseId: acquired.leaseId,
          toSession: target.handle,
          requestId: requestId(Date.now()),
        }),
      );
      expect(handed.owner.sessionId).toBe(target.sessionId);
      expect(handed.epoch).not.toBe(acquired.epoch);
      // The predecessor's kernel still carries the successor's lease value, so
      // its next action is re-admitted and the coordinator refuses it.
      const afterHandoff = payload<JsResult>(
        await call('js', {
          session: opened.handle,
          requestId: requestId(Date.now()),
          code: `const handoffCode = await (async () => { try { await cua.desktop.click({ x: 1, y: 1 }); return 'ran'; } catch (error) { return error.code; } })();
nodeRepl.write('RESULT ' + handoffCode);`,
        }),
      );
      expect(afterHandoff.text.trim()).toBe('RESULT OPERATION_NOT_OWNED');
      const oldHolder = await call('desktop_renew', {
        session: opened.handle,
        leaseId: handed.leaseId,
      });
      expect(oldHolder.structuredContent).toMatchObject({
        ok: false,
        error: { code: 'OPERATION_NOT_OWNED' },
      });
      expect(
        payload<{ leaseId: string }>(
          await call('desktop_renew', {
            session: target.handle,
            leaseId: handed.leaseId,
          }),
        ).leaseId,
      ).toBe(handed.leaseId);

      const paused = payload<{ pausedAt: string; epoch: string }>(
        await call('desktop_pause', {
          session: target.handle,
          requestId: requestId(Date.now()),
        }),
      );
      expect(paused.epoch).not.toBe(acquired.epoch);

      const afterPause = payload<JsResult>(
        await call('js', {
          session: opened.handle,
          requestId: requestId(Date.now()),
          code: `const refused = await (async () => { try { await cua.desktop.click({ x: 1, y: 1 }); return 'ran'; } catch (error) { return error.code; } })();
nodeRepl.write('RESULT ' + refused);`,
        }),
      );
      expect(/RESULT ([A-Z_]+)/.exec(afterPause.text)?.[1]).toBe(
        'OPERATION_NOT_OWNED',
      );
    } finally {
      try {
        await client.close();
      } finally {
        await runtime.dispose();
        await runtime.server.close();
      }
    }
  }, 30000);

  it('reports the platform desktop capabilities as unavailable without Computer Use', async () => {
    const root = fixture();
    const runtime = await createExperimentalNodeReplMcpServer(context(root), {
      stateDirectory: path.join(root, 'state'),
      nativeRoot: path.join(root, 'absent-native'),
      envBaseline: {},
      preloadCua: false,
    });
    const client = new Client({
      name: 'desktop-capability-truth',
      version: '1',
    });
    const [clientSide, serverSide] = InMemoryTransport.createLinkedPair();
    try {
      await runtime.server.connect(serverSide);
      await client.connect(clientSide);
      const capabilities = payload<CapabilitiesResult>(
        await client.callTool({ name: 'io_capabilities', arguments: {} }),
      );
      for (const name of [
        'io.desktop.apps',
        'io.desktop.accessibility',
        'io.desktop.screenshot',
        'io.desktop.input',
        'io.desktop.browser',
      ] as const) {
        const feature = capabilities.capabilities.features[name];
        expect(feature).toMatchObject({
          supported: false,
          reason: 'delegation-unavailable',
        });
        if (!feature.supported)
          expect(feature.detail).toContain(
            'The kernel does not preload Computer Use',
          );
      }
    } finally {
      await client.close();
      await runtime.dispose();
      await runtime.server.close();
    }
  }, 30000);

  it('drives every desktop bridge method through one real cell', async () => {
    const root = fixture();
    const runtime = await createExperimentalNodeReplMcpServer(context(root), {
      stateDirectory: path.join(root, 'state'),
      nativeRoot: path.join(root, 'absent-native'),
      envBaseline: {},
      preloadCua: false,
    });
    const client = new Client({ name: 'desktop-bridge', version: '1' });
    const [clientSide, serverSide] = InMemoryTransport.createLinkedPair();
    const call = async (name: string, args: Record<string, unknown> = {}) =>
      CallToolResultSchema.parse(
        await client.callTool({ name, arguments: args }, CallToolResultSchema),
      );
    const iso = /^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d{3}Z$/;
    try {
      await runtime.server.connect(serverSide);
      await client.connect(clientSide);
      const capabilities = payload<CapabilitiesResult>(
        await call('io_capabilities'),
      );
      const owner = payload<SessionDescriptor>(
        await call('session_open', {
          requestId: requestId(runtime.admission.retryTimestamp()),
          cwd: root,
        }),
      );
      const target = payload<SessionDescriptor>(
        await call('session_open', {
          requestId: requestId(runtime.admission.retryTimestamp()),
          cwd: root,
        }),
      );
      const ran = payload<JsResult>(
        await call('js', {
          session: owner.handle,
          requestId: requestId(runtime.admission.retryTimestamp()),
          code: `const cleanup = await (async () => {
  try {
    await nodeRepl.desktop.withLease({ requestId: nodeRepl.io.newRequestId() }, async () => { throw new Error('boom'); });
    return { threw: 'none' };
  } catch (error) {
    return { threw: error.message, state: (await nodeRepl.desktop.status()).state };
  }
})();
const inner = await nodeRepl.desktop.withLease({ requestId: nodeRepl.io.newRequestId() }, async (held) => {
  const seen = await nodeRepl.desktop.status({ leaseId: held.leaseId });
  return { state: seen.state, leaseId: held.leaseId };
});
const first = await nodeRepl.desktop.acquire({ requestId: nodeRepl.io.newRequestId() });
const renewed = await nodeRepl.desktop.renew({ leaseId: first.leaseId, aheadMs: 120000 });
const leased = await nodeRepl.desktop.status({ leaseId: first.leaseId });
const released = await nodeRepl.desktop.release({ leaseId: renewed.leaseId });
const paused = await nodeRepl.desktop.pause({ requestId: nodeRepl.io.newRequestId() });
const second = await nodeRepl.desktop.acquire({ requestId: nodeRepl.io.newRequestId() });
const handed = await nodeRepl.desktop.handoff({
  leaseId: second.leaseId,
  toSession: ${JSON.stringify(target.sessionId)},
  toGeneration: ${target.generation},
  requestId: nodeRepl.io.newRequestId(),
});
const transferred = await nodeRepl.desktop.status();
let pipeDenial = 'ran';
try {
  await nodeRepl.io.pipe.listen({
    requestId: nodeRepl.io.newRequestId(),
    endpoint: { kind: 'local', name: 'reclassify-fixture' },
  });
} catch (error) {
  pipeDenial = error.code;
}
nodeRepl.write('RESULT ' + JSON.stringify({ cleanup, inner, first, renewed, leased, released, paused, second, handed, transferred, pipeDenial }));`,
        }),
      );
      const resultText = /RESULT (\{[^\n]*\})/.exec(ran.text)?.[1];
      expect(resultText).toBeDefined();
      const result = JSON.parse(String(resultText)) as {
        cleanup: { threw: string; state: string };
        inner: { state: string; leaseId: string };
        first: {
          leaseId: string;
          epoch: string;
          acquiredAt: string;
          expiresAt: string;
          owner: { hostId: string; sessionId: string; generation: number };
        };
        renewed: { leaseId: string; expiresAt: string };
        leased: {
          state: string;
          epoch: string;
          inFlightActions: number;
          waiters: number;
          capabilities: CapabilitySet;
          holder: { leaseId: string };
        };
        released: {
          leaseId: string;
          releasedAt: string;
          quiesced: boolean;
          inFlightActions: number;
        };
        paused: { pausedAt: string; epoch: string };
        second: { leaseId: string };
        handed: {
          leaseId: string;
          epoch: string;
          owner: { sessionId: string };
        };
        transferred: {
          state: string;
          holder: { leaseId: string; owner: { sessionId: string } };
        };
        pipeDenial: string;
      };
      expect(result.cleanup).toEqual({ threw: 'boom', state: 'free' });
      expect(result.inner.state).toBe('held');
      expect(result.inner.leaseId).toEqual(expect.any(String));
      expect(result.first.owner).toMatchObject({
        hostId: capabilities.hostId,
        sessionId: owner.sessionId,
        generation: owner.generation,
      });
      expect(result.first.leaseId).toEqual(expect.any(String));
      expect(result.first.epoch).toEqual(expect.any(String));
      expect(result.first.acquiredAt).toMatch(iso);
      expect(result.first.expiresAt).toMatch(iso);
      expect(result.renewed.leaseId).toBe(result.first.leaseId);
      expect(Date.parse(result.renewed.expiresAt)).toBeGreaterThanOrEqual(
        Date.parse(result.first.expiresAt),
      );
      expect(result.leased).toMatchObject({
        state: 'held',
        epoch: result.first.epoch,
        inFlightActions: 0,
        holder: { leaseId: result.first.leaseId },
      });
      expect(typeof result.leased.waiters).toBe('number');
      expect(
        result.leased.capabilities.features['io.desktop.lease'].supported,
      ).toBe(true);
      expect(result.released).toMatchObject({
        leaseId: result.first.leaseId,
        quiesced: true,
        inFlightActions: 0,
      });
      expect(result.released.releasedAt).toMatch(iso);
      expect(result.paused.pausedAt).toMatch(iso);
      expect(result.paused.epoch).toEqual(expect.any(String));
      expect(result.handed.leaseId).not.toBe(result.second.leaseId);
      expect(result.handed.epoch).not.toBe(result.first.epoch);
      expect(result.handed.owner.sessionId).toBe(target.sessionId);
      expect(result.transferred).toMatchObject({
        state: 'held',
        holder: { leaseId: '', owner: { sessionId: target.sessionId } },
      });
      expect(result.pipeDenial).toBe('CAPABILITY_UNAVAILABLE');
    } finally {
      await client.close();
      await runtime.dispose();
      await runtime.server.close();
    }
  }, 30000);

  it('fences the predecessor kernel and arms the successor after a bridge handoff', async () => {
    const root = fixture();
    const runtime = await createExperimentalNodeReplMcpServer(context(root), {
      stateDirectory: path.join(root, 'state'),
      nativeRoot: path.join(root, 'absent-native'),
      envBaseline: {},
      preloadCua: true,
    });
    const client = new Client({ name: 'desktop-bridge-fence', version: '1' });
    const [clientSide, serverSide] = InMemoryTransport.createLinkedPair();
    await runtime.server.connect(serverSide);
    await client.connect(clientSide);
    const call = async (name: string, args: Record<string, unknown> = {}) =>
      CallToolResultSchema.parse(
        await client.callTool({ name, arguments: args }, CallToolResultSchema),
      );
    const probe = `const probe = async (run) => { try { await run(); return 'ran'; } catch (error) { return error.code + ':' + String(error.capability ?? ''); } };`;
    try {
      const predecessor = payload<SessionDescriptor>(
        await call('session_open', {
          requestId: requestId(Date.now()),
          cwd: root,
        }),
      );
      const successor = payload<SessionDescriptor>(
        await call('session_open', {
          requestId: requestId(Date.now()),
          cwd: root,
        }),
      );
      const handed = payload<JsResult>(
        await call('js', {
          session: predecessor.handle,
          requestId: requestId(Date.now()),
          code: `${probe}
const lease = await nodeRepl.desktop.acquire({ requestId: nodeRepl.io.newRequestId() });
const moved = await nodeRepl.desktop.handoff({ leaseId: lease.leaseId, toSession: ${JSON.stringify(successor.sessionId)}, toGeneration: ${successor.generation}, requestId: nodeRepl.io.newRequestId() });
const after = await probe(() => cua.desktop.click({}));
nodeRepl.write('RESULT ' + JSON.stringify({ owner: moved.owner.sessionId, after }));`,
        }),
      );
      const predecessorResult = JSON.parse(
        String(/RESULT (\{[^\n]*\})/.exec(handed.text)?.[1]),
      ) as { owner: string; after: string };
      expect(predecessorResult.owner).toBe(successor.sessionId);
      // The predecessor kernel still carries the lease value, so a refusal here
      // proves the caller check, not a missing lease.
      expect(predecessorResult.after.split(':')[0]).toBe('OPERATION_NOT_OWNED');
      const inherited = payload<JsResult>(
        await call('js', {
          session: successor.handle,
          requestId: requestId(Date.now()),
          code: `${probe}
await nodeRepl.desktop.status();
nodeRepl.write('RESULT ' + await probe(() => cua.desktop.click({})));`,
        }),
      );
      // Its own status reply names this kernel the holder, so the action is
      // admitted and only the driver rejects the empty argument.
      const successorCode = /RESULT ([^\n]+)/.exec(inherited.text)?.[1] ?? '';
      expect(successorCode).not.toBe('');
      expect(successorCode).not.toContain('OPERATION_NOT_OWNED');
      expect(successorCode).not.toContain('CAPABILITY_UNAVAILABLE');
    } finally {
      await client.close();
      await runtime.dispose();
      await runtime.server.close();
    }
  }, 30000);
});

describe('capability text follows the declared scope', () => {
  async function capabilities(script: {
    ownership: 'job' | 'cgroup' | 'process-group';
    pipeline?: boolean;
    terminal?: boolean;
  }): Promise<CapabilitiesResult> {
    const root = fixture();
    const backend = new ProcessBackendRouter({
      maxWorkers: 1,
      capabilities: () => ({
        byteSpawn: true,
        ...(script.pipeline === true ? { pipeline: true as const } : {}),
        ...(script.terminal === true ? { terminalProtocol: 1 as const } : {}),
        ownership: script.ownership,
        clock: { kind: 'monotonic', suspendAware: true },
        deadlineEnforcedNatively: true,
        detail: 'Selected fixture backend.',
      }),
      clock: () => ({
        capability: { kind: 'monotonic', suspendAware: true },
        nowMs: () => 1_000,
      }),
      create: () => {
        throw new Error('Capability observation must not create a worker.');
      },
    });
    const native = vi
      .spyOn(nativeExecutionModule, 'createNativeExecution')
      .mockReturnValue({
        backend,
        detail: 'Selected fixture backend.',
        descriptor: {
          kind: 'rust',
          version: 'fixture',
          workerIncarnation: null,
          cleanupScope: script.ownership,
        },
        endpointIdentityAvailable: false,
        nativePipesAvailable: false,
        oneWayPipesAvailable: false,
      });
    const discovery = vi
      .spyOn(shellEnginesModule, 'discoverShellEngines')
      .mockResolvedValue({
        engines: [],
        resolve: async () => ({
          ok: false,
          error: {
            code: 'CAPABILITY_UNAVAILABLE',
            phase: 'launch',
            message: 'No fixture shell.',
            retryable: false,
          },
        }),
        dispose: async () => ({ complete: true, pending: [] }),
      });
    let runtime:
      | Awaited<ReturnType<typeof createExperimentalNodeReplMcpServer>>
      | undefined;
    const client = new Client({ name: 'capability-text', version: '1' });
    try {
      runtime = await createExperimentalNodeReplMcpServer(context(root), {
        stateDirectory: path.join(root, 'state'),
        envBaseline: {},
        preloadCua: false,
      });
      const [a, b] = InMemoryTransport.createLinkedPair();
      await runtime.server.connect(b);
      await client.connect(a);
      return payload<CapabilitiesResult>(
        await client.callTool({ name: 'io_capabilities', arguments: {} }),
      );
    } finally {
      try {
        await client.close();
        await runtime?.dispose();
        await runtime?.server.close();
      } finally {
        discovery.mockRestore();
        native.mockRestore();
      }
    }
  }

  it.each([
    [
      'job',
      'io.cleanup.job',
      'Creation-time owned process Jobs with observed cleanup.',
      'one owned Job',
    ],
    [
      'cgroup',
      'io.cleanup.cgroup',
      'Atomic cgroup v2 placement with a proved empty-container observation.',
      'one owned cgroup',
    ],
    [
      'process-group',
      'io.cleanup.process-group',
      'Owned process groups with observed exit; emptiness cannot be proved.',
      'one owned process group',
    ],
  ] as const)(
    'keys cleanup and the pipeline noun on the %s scope',
    async (ownership, key, detail, noun) => {
      const result = await capabilities({ ownership, pipeline: true });
      expect(result.capabilities.features[key]).toMatchObject({
        supported: true,
        detail,
      });
      const pipeline = result.capabilities.features['io.process.pipeline'];
      expect(pipeline?.detail).toContain(noun);
    },
  );

  it('reports a provisioned pipe transport that denies user pipes', async () => {
    const root = fixture();
    const native = vi
      .spyOn(nativeExecutionModule, 'createNativeExecution')
      .mockReturnValue({
        backend: null,
        detail: 'No native backend.',
        descriptor: {
          kind: 'node-reference' as const,
          version: 'fixture',
          workerIncarnation: null,
          cleanupScope: null,
        },
        endpointIdentityAvailable: false,
        nativePipesAvailable: false,
        oneWayPipesAvailable: false,
      });
    const discovery = vi
      .spyOn(shellEnginesModule, 'discoverShellEngines')
      .mockResolvedValue({
        engines: [],
        resolve: async () => ({
          ok: false,
          error: {
            code: 'CAPABILITY_UNAVAILABLE',
            phase: 'launch',
            message: 'No fixture shell.',
            retryable: false,
          },
        }),
        dispose: async () => ({ complete: true, pending: [] }),
      });
    let runtime:
      | Awaited<ReturnType<typeof createExperimentalNodeReplMcpServer>>
      | undefined;
    const client = new Client({ name: 'pipe-denial', version: '1' });
    try {
      runtime = await createExperimentalNodeReplMcpServer(context(root), {
        stateDirectory: path.join(root, 'state'),
        envBaseline: {},
        preloadCua: false,
        pipeTransport: {
          capabilities: () => ({
            listen: false,
            connect: false,
            halfClose: false as const,
            bytePath: 'native' as const,
            detail: 'the worker hello declares userPipes unsupported',
          }),
          clock: () => ({
            capability: { kind: 'monotonic' as const, suspendAware: true },
            nowMs: () => 1_000,
          }),
          listen: async () => {
            throw new Error('unreachable');
          },
          accept: async () => {
            throw new Error('unreachable');
          },
          connect: async () => {
            throw new Error('unreachable');
          },
          cleanupOpen: async () => ({
            scope: 'process-group' as const,
            complete: true,
            certainty: 'proved' as const,
            pending: [],
          }),
        },
      });
      const [a, b] = InMemoryTransport.createLinkedPair();
      await runtime.server.connect(b);
      await client.connect(a);
      const result = payload<CapabilitiesResult>(
        await client.callTool({ name: 'io_capabilities', arguments: {} }),
      );
      expect(
        result.capabilities.features['io.pipe.local-duplex'],
      ).toMatchObject({
        supported: false,
        detail: 'the worker hello declares userPipes unsupported',
      });
      // Absence of the one-way declaration is the fact; it is never inferred
      // from the duplex capability or from a shipped adapter.
      expect(result.capabilities.features['io.pipe.named-one-way']).toEqual({
        supported: false,
        reason: 'not-implemented',
        detail: 'the worker hello declares userPipes unsupported',
      });
    } finally {
      try {
        await client.close();
        await runtime?.dispose();
        await runtime?.server.close();
      } finally {
        discovery.mockRestore();
        native.mockRestore();
      }
    }
  }, 30000);

  it.each([
    [
      'advertises a provisioned adapter before any hello',
      { oneWayPipesAvailable: true },
      { oneWayNarrowed: false, listen: true, detail: null },
      {
        supported: true,
        detail:
          'Native one-way named pipes with one declared direction and a one-direction close.',
      },
    ],
    [
      'narrows a provisioned adapter when the adopted hello lacks it',
      { oneWayPipesAvailable: true },
      { oneWayNarrowed: true, listen: true, detail: null },
      {
        supported: false,
        reason: 'not-implemented',
        detail:
          'Native one-way named pipes with one declared direction and a one-direction close.',
      },
    ],
    [
      'narrows a provisioned adapter when the hello denies user pipes',
      { oneWayPipesAvailable: true },
      {
        oneWayNarrowed: false,
        listen: false,
        detail: 'the worker hello declares userPipes unsupported',
      },
      {
        supported: false,
        reason: 'not-implemented',
        detail: 'the worker hello declares userPipes unsupported',
      },
    ],
    [
      'reports nothing when the manifest does not provision it',
      { oneWayPipesAvailable: false },
      { oneWayNarrowed: false, listen: true, detail: null },
      {
        supported: false,
        reason: 'not-implemented',
        detail:
          'Native one-way named pipes with one declared direction and a one-direction close.',
      },
    ],
  ] as const)('%s', async (_label, provisioned, transport, expected) => {
    const root = fixture();
    const native = vi
      .spyOn(nativeExecutionModule, 'createNativeExecution')
      .mockReturnValue({
        backend: null,
        detail: 'Selected fixture backend.',
        descriptor: {
          kind: 'node-reference' as const,
          version: 'fixture',
          workerIncarnation: null,
          cleanupScope: null,
        },
        endpointIdentityAvailable: false,
        nativePipesAvailable: false,
        ...provisioned,
      });
    const discovery = vi
      .spyOn(shellEnginesModule, 'discoverShellEngines')
      .mockResolvedValue({
        engines: [],
        resolve: async () => ({
          ok: false,
          error: {
            code: 'CAPABILITY_UNAVAILABLE',
            phase: 'launch',
            message: 'No fixture shell.',
            retryable: false,
          },
        }),
        dispose: async () => ({ complete: true, pending: [] }),
      });
    let runtime:
      | Awaited<ReturnType<typeof createExperimentalNodeReplMcpServer>>
      | undefined;
    const client = new Client({ name: 'one-way-capability', version: '1' });
    try {
      runtime = await createExperimentalNodeReplMcpServer(context(root), {
        stateDirectory: path.join(root, 'state'),
        envBaseline: {},
        preloadCua: false,
        pipeTransport: {
          capabilities: () => ({
            listen: transport.listen,
            connect: transport.listen,
            halfClose: false as const,
            bytePath: 'native' as const,
            oneWay: false,
            oneWayNarrowed: transport.oneWayNarrowed,
            detail: transport.detail,
          }),
          clock: () => ({
            capability: { kind: 'monotonic' as const, suspendAware: true },
            nowMs: () => 1_000,
          }),
          listen: async () => {
            throw new Error('unreachable');
          },
          accept: async () => {
            throw new Error('unreachable');
          },
          connect: async () => {
            throw new Error('unreachable');
          },
          cleanupOpen: async () => ({
            scope: 'process-group' as const,
            complete: true,
            certainty: 'proved' as const,
            pending: [],
          }),
        },
      });
      const [a, b] = InMemoryTransport.createLinkedPair();
      await runtime.server.connect(b);
      await client.connect(a);
      const result = payload<CapabilitiesResult>(
        await client.callTool({ name: 'io_capabilities', arguments: {} }),
      );
      expect(result.capabilities.features['io.pipe.named-one-way']).toEqual(
        expected,
      );
    } finally {
      try {
        await client.close();
        await runtime?.dispose();
        await runtime?.server.close();
      } finally {
        discovery.mockRestore();
        native.mockRestore();
      }
    }
  });

  it('publishes the default shell, the unavailable profile switch and the observed timing rows', async () => {
    const root = fixture();
    const backend = new ProcessBackendRouter({
      maxWorkers: 1,
      capabilities: () => ({
        byteSpawn: true,
        ownership: 'job',
        clock: { kind: 'monotonic', suspendAware: true },
        deadlineEnforcedNatively: true,
        detail: 'Selected fixture backend.',
      }),
      clock: () => ({
        capability: { kind: 'monotonic', suspendAware: true },
        nowMs: () => 1_000,
      }),
      create: () => {
        throw new Error('Capability observation must not create a worker.');
      },
    });
    const engine = {
      engine: 'bash' as const,
      path: '/fixture/bin/bash',
      version: '5.2.0',
      platform: process.platform,
    };
    const native = vi
      .spyOn(nativeExecutionModule, 'createNativeExecution')
      .mockReturnValue({
        backend,
        detail: 'Selected fixture backend.',
        descriptor: {
          kind: 'rust',
          version: 'fixture',
          workerIncarnation: null,
          cleanupScope: 'job',
        },
        endpointIdentityAvailable: false,
        nativePipesAvailable: false,
        oneWayPipesAvailable: false,
      });
    const discovery = vi
      .spyOn(shellEnginesModule, 'discoverShellEngines')
      .mockResolvedValue({
        engines: [engine],
        resolve: async () => ({
          ok: false,
          error: {
            code: 'CAPABILITY_UNAVAILABLE',
            phase: 'launch',
            message: 'No fixture shell.',
            retryable: false,
          },
        }),
        dispose: async () => ({ complete: true, pending: [] }),
      });
    let runtime:
      | Awaited<ReturnType<typeof createExperimentalNodeReplMcpServer>>
      | undefined;
    const client = new Client({ name: 'capability-shells', version: '1' });
    const [clientSide, serverSide] = InMemoryTransport.createLinkedPair();
    const call = async (name: string, args: Record<string, unknown> = {}) =>
      CallToolResultSchema.parse(
        await client.callTool({ name, arguments: args }, CallToolResultSchema),
      );
    try {
      runtime = await createExperimentalNodeReplMcpServer(context(root), {
        stateDirectory: path.join(root, 'state'),
        envBaseline: {},
        preloadCua: false,
      });
      await runtime.server.connect(serverSide);
      await client.connect(clientSide);
      const idle = payload<CapabilitiesResult>(await call('io_capabilities'));
      expect(idle.defaultShell).toEqual({
        engine: engine.engine,
        path: engine.path,
        version: engine.version,
      });
      expect(idle.profiles).toEqual({
        supported: false,
        detail:
          'Shell startup profiles are selected explicitly per request; configuration profile switching is unavailable.',
      });
      expect(idle.timings).toEqual([
        { stage: 'admission', samples: 0, p50Ms: null, p95Ms: null },
        { stage: 'queue', samples: 0, p50Ms: null, p95Ms: null },
        { stage: 'first-byte', samples: 0, p50Ms: null, p95Ms: null },
        { stage: 'native-dispatch', samples: 0, p50Ms: null, p95Ms: null },
        { stage: 'rendering', samples: 0, p50Ms: null, p95Ms: null },
      ]);

      const session = payload<SessionDescriptor>(
        await call('session_open', {
          requestId: requestId(runtime.admission.retryTimestamp()),
          cwd: root,
        }),
      );
      const ran = payload<JsResult>(
        await call('js', {
          session: session.handle,
          requestId: requestId(runtime.admission.retryTimestamp()),
          code: 'nodeRepl.write(String(1 + 1));',
        }),
      );
      expect(ran).toMatchObject({ terminal: 'succeeded' });
      const observed = payload<CapabilitiesResult>(
        await call('io_capabilities'),
      );
      const queue = observed.timings.find((row) => row.stage === 'queue');
      expect(queue).toMatchObject({ samples: 1 });
      expect(typeof queue?.p50Ms).toBe('number');
    } finally {
      try {
        await client.close();
        await runtime?.dispose();
        await runtime?.server.close();
      } finally {
        discovery.mockRestore();
        native.mockRestore();
      }
    }
  }, 30000);

  it('reports tee and hash from their capture and copy implementations', async () => {
    const result = await capabilities({ ownership: 'job' });
    const tee = result.capabilities.features['io.tee'];
    expect(tee.supported).toBe(true);
    if (tee.supported) expect(tee.detail).toContain('capture store');
    const hash = result.capabilities.features['io.hash'];
    expect(hash.supported).toBe(true);
    if (hash.supported) expect(hash.detail).toContain('sha-256');
  });

  it('keeps the ConPTY sentence on win32 and drops it elsewhere', () => {
    const sentence =
      'Native terminal protocol v1 with explicit input/output streams, resize, directional close and retained cleanup ownership.';
    expect(nativeTerminalDetail('win32')).toBe(
      sentence +
        ' Supported on Windows 11 build 26100 and later, where ConPTY is always present; a host without a usable ConPTY refuses a terminal launch with NATIVE_CONSOLE_FAILED.',
    );
    expect(nativeTerminalDetail('linux')).toBe(sentence);
  });
});
