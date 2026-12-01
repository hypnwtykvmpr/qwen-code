/**
 * @license
 * SPDX-License-Identifier: Apache-2.0
 */

import { describe, expect, it } from 'vitest';

import {
  assembleDiagnosticBundle,
  assembleWithinBudget,
  DiagnosticCollector,
  diagnosticNextStep,
  diagnosticRowBound,
  MAX_DURATIONS_PER_STAGE,
  MAX_ERRORS,
  type DiagnosticSources,
} from './diagnostics.js';
import { diagnose, registerDiagnosticTools } from './diagnostic-tools.js';
import { stampReply } from './clock-transport.js';
import type { formatToolResult } from './mcp-response.js';
import type {
  BackendDescriptor,
  DiagnosticBundle,
  DrainStatus,
  TimingSample,
} from './types.js';

function backend(): BackendDescriptor {
  return {
    broker: { kind: 'typescript', version: '0.0.0-test' },
    kernel: {
      kind: 'node-persistent',
      nodeVersion: 'v0-test',
      processId: 4242,
    },
    native: {
      kind: 'rust',
      version: '1.0',
      workerIncarnation: null,
      cleanupScope: 'job',
    },
  };
}

const SENTINEL_CWD = '/sentinel/cwd';
const SENTINEL_PROGRAM = 'sentinel-program';
const SENTINEL_MESSAGE = 'sentinel error message';
const SENTINEL_WARNING = 'sentinel recovery warning';

function drainStatus(): DrainStatus {
  return {
    drainId: 'drain-1',
    requestId: 'req-1',
    brokerInstance: 'broker-1',
    state: 'stopping',
    beganAt: '2026-01-01T00:00:00.000Z',
    deadlineAt: '2026-01-01T00:10:00.000Z',
    onDeadline: 'abort',
    admission: 'stopped',
    committed: 'none',
    resultAt: null,
    cleanup: {
      complete: false,
      pending: [],
      scope: 'job',
      certainty: 'uncertain',
    },
    remaining: { operations: [], nextCursor: null, total: 0 },
  } as DrainStatus;
}

interface FakeOptions {
  readonly sessions?: number;
  readonly stuck?: number;
  readonly drainActive?: DrainStatus | null;
  readonly drainImplemented?: boolean;
  readonly drainRetained?: number;
  readonly workers?: {
    total: number;
    incarnation: 'none' | 'single' | 'multiple' | 'unobserved';
  };
  readonly workerIncarnation?: string | null;
}

function sources(
  options: FakeOptions = {},
): DiagnosticSources & { extra: Record<string, unknown> } {
  const sessionCount = options.sessions ?? 1;
  const stuck = options.stuck ?? 0;
  return {
    extra: {
      cwd: SENTINEL_CWD,
      program: SENTINEL_PROGRAM,
      warning: SENTINEL_WARNING,
    },
    limits: { paginationMax: 64, resultMaxBytes: 1_000_000 },
    identity: () => ({
      hostId: 'host-1',
      brokerInstance: 'broker-1',
      protocolVersion: '1.0',
    }),
    describeBackend: backend,
    sessions: (selector, rowLimit) => ({
      rows: Array.from(
        { length: Math.min(sessionCount, rowLimit) },
        (_, index) => ({
          sessionId:
            selector === null ? `session-${index}` : selector.sessionId,
          generation: selector === null ? 1 : selector.generation,
          state: 'open' as const,
          activeJobs: 1,
          queuedEvaluations: 0,
          expiresAt: '2026-01-01T00:05:00.000Z',
        }),
      ),
      total: sessionCount,
    }),
    capacity: (selector) => ({
      rows: [
        {
          name: 'operations.activeGlobal',
          used: 1,
          limit: 8,
          scope: 'global' as const,
        },
        ...(selector === null
          ? []
          : [
              {
                name: 'operations.activePerSession',
                used: 1,
                limit: 4,
                scope: 'session' as const,
              },
            ]),
      ],
      unavailable: ['streams.residentBytesGlobal'],
    }),
    records: () => ({ admissions: 3, pinned: 1, cap: 128, pending: 2 }),
    drain: () => ({
      active: options.drainActive ?? null,
      retained: options.drainRetained ?? 0,
      cap: 4,
      implemented:
        options.drainImplemented ?? options.drainActive !== undefined,
    }),
    artifacts: () => ({
      available: true as const,
      value: {
        count: 2,
        reservedBytes: 10,
        quotaBytes: 100,
        oldestExpiresAt: '2026-01-02T00:00:00.000Z',
        recovery: 'complete' as const,
      },
    }),
    nativeObservation: (selector) => ({
      available: true as const,
      value: {
        workers: options.workers ?? {
          total: 1,
          incarnation: 'single' as const,
        },
        workerIncarnation:
          'workerIncarnation' in options
            ? (options.workerIncarnation ?? null)
            : 'inc-1',
        cleanupScope: 'job',
        cleanupPending: 1,
        stuckCleanup: Array.from({ length: stuck }, (_, index) => ({
          operationId: `op-${index}`,
          ageMs: 5000 + index,
        })),
        stuckTotal: stuck,
        endpointPending: 0,
        workerPending: 1,
        ...(selector === null ? {} : {}),
      },
    }),
    resolveSession: (handle) =>
      handle === 'good-handle'
        ? {
            ok: true,
            selector: { sessionId: 'session-1', generation: 2 },
            descriptor: {
              sessionId: 'session-1',
              generation: 2,
              state: 'closed',
              hostId: 'host-1',
              brokerInstance: 'broker-1',
              expiresAt: null,
            } as never,
          }
        : {
            ok: false,
            error: {
              code: 'SESSION_UNKNOWN',
              phase: 'lookup',
              message: 'unknown',
              retryable: false,
              certainty: 'proved',
            },
          },
    nowIso: () => '2026-01-01T00:00:00.000Z',
  };
}

function collector(
  instrumented: ReadonlyArray<TimingSample['stage']> = [],
): DiagnosticCollector {
  return new DiagnosticCollector({
    nowIso: () => '2026-01-01T00:00:00.000Z',
    instrumentedStages: instrumented,
  });
}

function assemble(input: {
  sources: DiagnosticSources;
  collector: DiagnosticCollector;
  selector?: { sessionId: string; generation: number } | null;
  rowBound?: number;
}): DiagnosticBundle {
  return assembleDiagnosticBundle({
    sources: input.sources,
    collector: input.collector,
    selector: input.selector ?? null,
    rowBound: input.rowBound ?? 32,
    generatedAt: '2026-01-01T00:00:01.000Z',
  });
}

describe('diagnostic collector windows', () => {
  it('reports uninstrumented stages as unavailable, not as zero samples', () => {
    const bundle = assemble({ sources: sources(), collector: collector() });
    expect(bundle.timings).toEqual([]);
    expect(bundle.coverage?.timingsUnavailable).toEqual([
      'admission',
      'queue',
      'launch',
      'first-byte',
      'native-dispatch',
      'rendering',
      'cleanup',
    ]);
  });

  it('reports a declared instrumented stage with no event as zero samples and null percentiles', () => {
    const bundle = assemble({
      sources: sources(),
      collector: collector(['launch']),
    });
    expect(bundle.timings).toEqual([
      { stage: 'launch', samples: 0, p50Ms: null, p95Ms: null },
    ]);
    expect(bundle.coverage?.timingsUnavailable).toEqual([
      'admission',
      'queue',
      'first-byte',
      'native-dispatch',
      'rendering',
      'cleanup',
    ]);
  });

  it('bounds per-stage durations and counts evictions', () => {
    const window = collector(['launch']);
    for (let index = 0; index < MAX_DURATIONS_PER_STAGE + 72; index += 1) {
      window.timing('launch', index + 1);
    }
    const bundle = assemble({ sources: sources(), collector: window });
    const launch = bundle.timings.find((sample) => sample.stage === 'launch');
    expect(launch?.samples).toBe(MAX_DURATIONS_PER_STAGE);
    expect(bundle.coverage?.timingSamplesEvicted).toBe(72);
    expect(launch?.p95Ms).not.toBeNull();
  });

  it('bounds the error window and counts evictions', () => {
    const window = collector();
    for (let index = 0; index < MAX_ERRORS + 8; index += 1) {
      window.error({
        code: 'INTERNAL',
        phase: 'running',
        at: `2026-01-01T00:00:${String(index % 60).padStart(2, '0')}.000Z`,
      });
    }
    const bundle = assemble({ sources: sources(), collector: window });
    expect(bundle.recentErrors).toHaveLength(MAX_ERRORS);
    expect(bundle.coverage?.recentErrorsEvicted).toBe(8);
  });
});

describe('structural projection', () => {
  it('never serializes sentinel carrier fields or raw messages', () => {
    const window = collector();
    window.error({
      code: 'NATIVE_ERROR',
      phase: 'running',
      at: '2026-01-01T00:00:00.000Z',
      nativeCode: 123,
      certainty: 'uncertain',
      partialOutput: { retainedBytes: 42 },
      cleanup: { scope: 'job', complete: false },
    });
    const bundle = assemble({ sources: sources(), collector: window });
    const serialized = JSON.stringify(bundle);
    for (const sentinel of [
      SENTINEL_CWD,
      SENTINEL_PROGRAM,
      SENTINEL_MESSAGE,
      SENTINEL_WARNING,
    ]) {
      expect(serialized).not.toContain(sentinel);
    }
    expect(bundle.recentErrors[0]).not.toHaveProperty('message');
    expect(bundle.recentErrors[0].nextStep).toBe(diagnosticNextStep('running'));
    expect(bundle.capacity.dimensions.map((row) => row.name)).toEqual([
      'operations.activeGlobal',
    ]);
    expect(bundle.coverage?.admissionPending).toBe(2);
    expect(bundle.coverage?.capacityUnavailable).toEqual([
      'streams.residentBytesGlobal',
    ]);
  });

  it('selects only the documented backend fields', () => {
    const bundle = assemble({ sources: sources(), collector: collector() });
    expect(Object.keys(bundle.backend).sort()).toEqual([
      'broker',
      'kernel',
      'native',
    ]);
    expect(Object.keys(bundle.backend.kernel).sort()).toEqual([
      'kind',
      'nodeVersion',
      'processId',
    ]);
  });
});

describe('selection and coverage', () => {
  it('filters error history to the selected current generation', () => {
    const window = collector();
    window.error({
      code: 'SESSION_CLOSED',
      phase: 'running',
      at: '2026-01-01T00:00:00.000Z',
      owner: { sessionId: 's1', generation: 2 },
    });
    window.error({
      code: 'SESSION_UNKNOWN',
      phase: 'running',
      at: '2026-01-01T00:00:01.000Z',
      owner: { sessionId: 's1', generation: 3 },
    });
    window.error({
      code: 'INTERNAL',
      phase: 'running',
      at: '2026-01-01T00:00:02.000Z',
    });

    const filtered = assemble({
      sources: sources(),
      collector: window,
      selector: { sessionId: 's1', generation: 2 },
    });
    expect(filtered.recentErrors.map((row) => row.code)).toEqual([
      'SESSION_CLOSED',
    ]);
    expect(filtered.coverage?.sessions.total).toBe(1);

    const unfiltered = assemble({ sources: sources(), collector: window });
    expect(unfiltered.recentErrors.map((row) => row.code)).toEqual([
      'SESSION_CLOSED',
      'SESSION_UNKNOWN',
      'INTERNAL',
    ]);
  });

  it('bounds session and stuck rows and reports the omitted counts', () => {
    const bundle = assemble({
      sources: sources({ sessions: 40, stuck: 40 }),
      collector: collector(),
      rowBound: 32,
    });
    expect(bundle.sessions).toHaveLength(32);
    expect(bundle.coverage?.sessions).toEqual({ total: 40, omitted: 8 });
    expect(bundle.native.stuckCleanup).toHaveLength(32);
    expect(bundle.coverage?.stuckCleanup).toEqual({
      total: 40,
      omitted: 8,
      endpointPending: 0,
      workerPending: 1,
    });
  });

  it('keeps scalar totals while reporting omitted error rows under fitting', () => {
    const window = collector();
    for (let index = 0; index < 10; index += 1) {
      window.error({
        code: 'INTERNAL',
        phase: 'running',
        at: '2026-01-01T00:00:00.000Z',
      });
    }
    const bundle = assemble({
      sources: sources(),
      collector: window,
      rowBound: 4,
    });
    expect(bundle.recentErrors).toHaveLength(4);
    expect(bundle.coverage?.recentErrorsOmitted).toBe(6);
    expect(bundle.records.admissions).toBe(3);
    expect(bundle.artifacts.reservedBytes).toBe(10);
  });
});

describe('honest absences', () => {
  it('reports an absent drain controller as not implemented while counting retained records', () => {
    const bundle = assemble({
      sources: sources({ drainRetained: 3, drainImplemented: false }),
      collector: collector(),
    });
    expect(bundle.drain.active).toBeNull();
    expect(bundle.drain.retained).toBe(3);
    expect(bundle.coverage?.drain).toBe('not-implemented');
  });

  it('reports an observed drain controller when one exists', () => {
    const bundle = assemble({
      sources: sources({ drainActive: drainStatus(), drainImplemented: true }),
      collector: collector(),
    });
    expect(bundle.drain.active?.drainId).toBe('drain-1');
    expect(bundle.coverage?.drain).toBe('observed');
  });

  it('never invents a worker incarnation for none, multiple or unobserved', () => {
    for (const incarnation of ['none', 'multiple', 'unobserved'] as const) {
      const bundle = assemble({
        sources: sources({
          workers: { total: incarnation === 'none' ? 0 : 2, incarnation },
          workerIncarnation: null,
        }),
        collector: collector(),
      });
      expect(bundle.native.workerIncarnation).toBeNull();
      expect(bundle.coverage?.workers.incarnation).toBe(incarnation);
    }
  });

  it('keeps cleanup age stable across repeated assemblies', () => {
    const fake = sources({ stuck: 1 });
    const first = assemble({ sources: fake, collector: collector() });
    const second = assemble({ sources: fake, collector: collector() });
    expect(first.native.stuckCleanup).toEqual(second.native.stuckCleanup);
  });
});

describe('result fitting', () => {
  it('fits the actual registered MCP result including its fresh clock metadata', async () => {
    const base = sources();
    const original = await diagnose(
      { sources: base, collector: collector() },
      {},
    );
    const innerSize = Buffer.byteLength(JSON.stringify(original), 'utf8');
    const invoke = async (budget: number) => {
      let handler!: (input: {
        session?: string;
      }) => Promise<ReturnType<typeof formatToolResult>>;
      registerDiagnosticTools(
        {
          registerTool: (
            _name: string,
            _config: unknown,
            action: typeof handler,
          ) => {
            handler = action;
          },
        } as never,
        {
          sources: {
            ...base,
            limits: { ...base.limits, resultMaxBytes: budget },
          },
          collector: collector(),
        },
      );
      const result = await handler({});
      const stamped = stampReply({ jsonrpc: '2.0', id: 1, result });
      if (!('result' in stamped)) throw new Error('expected a result');
      return {
        result,
        bytes: Buffer.byteLength(JSON.stringify(stamped.result), 'utf8'),
      };
    };
    const tooSmall = await invoke(innerSize + 64);
    expect(tooSmall.result.structuredContent).toMatchObject({
      ok: false,
      error: { code: 'RESPONSE_TOO_LARGE' },
    });
    const room = await invoke(10000);
    expect(room.result.structuredContent).toMatchObject({ ok: true });
    expect(room.bytes).toBeLessThanOrEqual(10000);
  });
  it('shrinks detail rows until the measured result fits and keeps coverage totals', () => {
    const window = collector();
    for (let index = 0; index < 20; index += 1) {
      window.error({
        code: 'INTERNAL',
        phase: 'running',
        at: '2026-01-01T00:00:00.000Z',
      });
    }
    const base = sources({ sessions: 20, stuck: 20 });
    const fake: DiagnosticSources = {
      ...base,
      limits: { ...base.limits, resultMaxBytes: 6000 },
    };
    const bundle = assembleWithinBudget(
      {
        sources: fake,
        collector: window,
        selector: null,
        rowBound: 32,
        generatedAt: '2026-01-01T00:00:01.000Z',
      },
      (candidate) => Buffer.byteLength(JSON.stringify(candidate), 'utf8'),
    );
    expect(bundle).not.toBeNull();
    const rows = bundle!.sessions.length;
    expect(rows).toBeLessThan(20);
    expect(bundle!.coverage?.sessions).toEqual({
      total: 20,
      omitted: 20 - rows,
    });
    expect(bundle!.coverage?.recentErrorsOmitted).toBeGreaterThan(0);
  });

  it('returns null when even metadata cannot fit', () => {
    const bundle = assembleWithinBudget(
      {
        sources: sources(),
        collector: collector(),
        selector: null,
        rowBound: 32,
        generatedAt: '2026-01-01T00:00:01.000Z',
      },
      () => 10_000_000,
    );
    expect(bundle).toBeNull();
  });
});

describe('io_diagnose registration', () => {
  it('registers a read-only tool with only an optional session input', () => {
    const tools: Array<{ name: string; options: Record<string, unknown> }> = [];
    const server = {
      registerTool: (name: string, options: Record<string, unknown>) => {
        tools.push({ name, options });
      },
    } as unknown as Parameters<typeof registerDiagnosticTools>[0];
    registerDiagnosticTools(server, {
      sources: sources(),
      collector: collector(),
    });
    expect(tools).toHaveLength(1);
    const [tool] = tools;
    expect(tool.name).toBe('io_diagnose');
    expect(
      Object.keys(tool.options['inputSchema'] as Record<string, unknown>),
    ).toEqual(['session']);
    expect(tool.options['annotations']).toEqual({
      readOnlyHint: true,
      destructiveHint: false,
      idempotentHint: true,
      openWorldHint: false,
    });
  });

  it('does not record its own successful read as an error event', async () => {
    const window = collector();
    for (let index = 0; index < 3; index += 1) {
      window.error({
        code: 'INTERNAL',
        phase: 'running',
        at: '2026-01-01T00:00:00.000Z',
      });
    }
    await diagnose({ sources: sources(), collector: window }, {});
    expect(window.errorCount()).toBe(3);
  });
});

describe('io_diagnose', () => {
  it('returns a bundle without a selector', async () => {
    const result = await diagnose(
      { sources: sources(), collector: collector() },
      {},
    );
    expect(result.ok).toBe(true);
    if (!result.ok) return;
    expect(result.result.schemaVersion).toBe(1);
    expect(result.result.coverage?.since).toBe('2026-01-01T00:00:00.000Z');
  });

  it('admits a closed current-generation session through the pure selector', async () => {
    const result = await diagnose(
      { sources: sources(), collector: collector() },
      { session: 'good-handle' },
    );
    expect(result.ok).toBe(true);
    if (!result.ok) return;
    expect(result.response.session?.state).toBe('closed');
    expect(result.result.sessions[0]?.generation).toBe(2);
  });

  it('returns the selector error without a session context', async () => {
    const result = await diagnose(
      { sources: sources(), collector: collector() },
      { session: 'bad-handle' },
    );
    expect(result.ok).toBe(false);
    if (result.ok) return;
    expect(result.error.code).toBe('SESSION_UNKNOWN');
    expect(result.response.session).toBeNull();
  });

  it('returns RESPONSE_TOO_LARGE when no fitting exists', async () => {
    const fake = sources();
    const oversized: DiagnosticSources = {
      ...fake,
      limits: { ...fake.limits, resultMaxBytes: 10 },
    };
    const result = await diagnose(
      { sources: oversized, collector: collector() },
      {},
    );
    expect(result.ok).toBe(false);
    if (result.ok) return;
    expect(result.error.code).toBe('RESPONSE_TOO_LARGE');
  });

  it('applies the configured row bound', () => {
    expect(diagnosticRowBound(8)).toBe(8);
    expect(diagnosticRowBound(64)).toBe(32);
    expect(diagnosticRowBound(0)).toBe(0);
  });
});

describe('CAP-06.1 diagnostics answer while the native partition is undecided', () => {
  it('CAP-06.1 returns a bundle with the partition marked unavailable and no fabricated zeros', async () => {
    for (const reason of ['proof-unavailable', 'not-instrumented'] as const) {
      const fake = sources();
      const midTeardown: DiagnosticSources = {
        ...fake,
        // A represented subject is requested-but-unproved: the provable subset
        // survives, the partition cannot be decided.
        nativeObservation: () => ({
          available: false,
          reason,
          ...(reason === 'proof-unavailable'
            ? {
                partial: {
                  workers: { total: 1, incarnation: 'single' as const },
                  workerIncarnation: 'inc-1',
                  cleanupScope: 'process-group' as const,
                  cleanupPending: null,
                  stuckCleanup: null,
                  stuckTotal: null,
                  endpointPending: null,
                  workerPending: null,
                },
              }
            : {}),
        }),
      };
      const result = await diagnose(
        { sources: midTeardown, collector: collector() },
        {},
      );
      expect(result.ok, reason).toBe(true);
      if (!result.ok) return;
      const bundle = result.result;
      expect(bundle.coverage?.nativePartition, reason).toBe('unavailable');
      expect(bundle.coverage?.nativePartitionReason, reason).toBe(reason);
      // Every partition-dependent number is unavailable, never an observed zero.
      expect(bundle.native.cleanupPending, reason).toBeNull();
      expect(bundle.native.stuckCleanup, reason).toBeNull();
      expect(bundle.coverage?.stuckCleanup, reason).toEqual({
        total: null,
        omitted: null,
        endpointPending: null,
        workerPending: null,
      });
      expect(bundle.coverage?.workers.total, reason).toBe(
        reason === 'proof-unavailable' ? 1 : null,
      );
      // The independent sections stay answered.
      expect(bundle.sessions.length, reason).toBeGreaterThan(0);
      expect(bundle.capacity.dimensions.length, reason).toBeGreaterThan(0);
      expect(bundle.coverage?.capacityUnavailable, reason).toEqual([
        'streams.residentBytesGlobal',
      ]);
      expect(bundle.records, reason).toEqual({
        admissions: 3,
        pinned: 1,
        cap: 128,
      });
      expect(bundle.drain.active, reason).toBeNull();
      expect(bundle.artifacts, reason).toEqual({
        count: 2,
        reservedBytes: 10,
        quotaBytes: 100,
        oldestExpiresAt: '2026-01-02T00:00:00.000Z',
      });
      expect(Array.isArray(bundle.timings), reason).toBe(true);
      expect(Array.isArray(bundle.recentErrors), reason).toBe(true);
      // The provable native subset is still reported.
      if (reason === 'proof-unavailable') {
        expect(bundle.native.cleanupScope).toBe('process-group');
        expect(bundle.native.workerIncarnation).toBe('inc-1');
      } else {
        expect(bundle.native.cleanupScope).toBeNull();
        expect(bundle.native.workerIncarnation).toBeNull();
      }
      expect(result.response.session, reason).toBeNull();
    }
  });
});

describe('red-line regressions', () => {
  it('keeps zero rows when the row bound is zero', () => {
    const window = collector();
    for (let index = 0; index < 6; index += 1) {
      window.error({
        code: 'INTERNAL',
        phase: 'running',
        at: '2026-01-01T00:00:00.000Z',
      });
    }
    const bundle = assemble({
      sources: sources({ sessions: 5, stuck: 5 }),
      collector: window,
      rowBound: 0,
    });
    expect(bundle.recentErrors).toEqual([]);
    expect(bundle.sessions).toEqual([]);
    expect(bundle.native.stuckCleanup).toEqual([]);
    expect(bundle.coverage?.recentErrorsOmitted).toBe(6);
    expect(bundle.coverage?.sessions).toEqual({ total: 5, omitted: 5 });
    expect(bundle.coverage?.stuckCleanup.omitted).toBe(5);
  });

  it('ingests a detached record and never retains extra payload fields', () => {
    const window = collector();
    const hostile = {
      code: 'INTERNAL',
      phase: 'running' as const,
      at: '2026-01-01T00:00:00.000Z',
      message: 'SENTINEL-MESSAGE',
      path: '/SENTINEL/PATH',
      source: 'SENTINEL-SOURCE',
      owner: { sessionId: 's1', generation: 1 },
      extra: { nested: 'SENTINEL-EXTRA' },
    };
    window.error(hostile as never);
    const first = window.errorWindow(null).facts[0];
    expect(JSON.stringify(first)).not.toContain('SENTINEL');
    expect(window.errorCount()).toBe(1);

    hostile.owner.sessionId = 'mutated-after-ingest';
    const second = window.errorWindow(null).facts[0];
    expect(second).not.toBe(first);
    expect(second.owner?.sessionId).toBe('s1');
  });

  it('rejects malformed facts instead of storing them', () => {
    const window = collector();
    window.error({
      code: '' as never,
      phase: 'running',
      at: '2026-01-01T00:00:00.000Z',
    });
    window.error({
      code: 'INTERNAL',
      phase: 'not-a-phase' as never,
      at: '2026-01-01T00:00:00.000Z',
    });
    window.error({
      code: 'INTERNAL',
      phase: 'running',
      at: '2026-01-01T00:00:00.000Z',
      nativeCode: 1.5,
    });
    window.error({
      code: 'INTERNAL',
      phase: 'running',
      at: '2026-01-01T00:00:00.000Z',
      partialOutput: { retainedBytes: -1 },
    });
    window.error({
      code: 'INTERNAL',
      phase: 'running',
      at: '2026-01-01T00:00:00.000Z',
      cleanup: { scope: 'nope' as never, complete: true },
    });
    expect(window.errorCount()).toBe(0);
  });

  it('accepts only public codes and occurrence timestamps while dropping unrecognized optional carriers', () => {
    const window = collector();
    const at = '2026-01-01T00:00:00.000Z';
    window.error({ code: 'PRIVATE-PAYLOAD' as never, phase: 'running', at });
    window.error({ code: 'INTERNAL', phase: 'running', at: 'PRIVATE-PAYLOAD' });
    expect(window.errorCount()).toBe(0);
    window.error({
      code: 'NATIVE_ERROR',
      phase: 'running',
      at,
      requestId: 'PRIVATE-PAYLOAD',
      operationId: 'PRIVATE-PAYLOAD',
      nativeCode: 'PRIVATE-PAYLOAD',
    });
    expect(window.errorWindow(null).facts).toEqual([
      { code: 'NATIVE_ERROR', phase: 'running', at },
    ]);
    const requestId = `r1.1700000000000.${'a'.repeat(32)}`;
    const operationId = `op.${'b'.repeat(32)}`;
    window.error({
      code: 'NATIVE_ERROR',
      phase: 'running',
      at,
      requestId,
      operationId,
      nativeCode: 'DEADLINE_ELAPSED',
    });
    window.error({
      code: 'NATIVE_ERROR',
      phase: 'running',
      at,
      nativeCode: 'ENOENT',
    });
    window.error({ code: 'NATIVE_ERROR', phase: 'running', at, nativeCode: 5 });
    expect(window.errorWindow(null).facts.slice(1)).toEqual([
      {
        code: 'NATIVE_ERROR',
        phase: 'running',
        at,
        requestId,
        operationId,
        nativeCode: 'DEADLINE_ELAPSED',
      },
      { code: 'NATIVE_ERROR', phase: 'running', at, nativeCode: 'ENOENT' },
      { code: 'NATIVE_ERROR', phase: 'running', at, nativeCode: 5 },
    ]);
  });

  it('carries a Win32 error number in canonical decimal text only', () => {
    const window = collector();
    const at = '2026-01-01T00:00:00.000Z';
    for (const nativeCode of [
      '193',
      '5',
      '4294967295',
      '0193',
      '193x',
      '-5',
      '4294967296',
      'PRIVATE-PAYLOAD',
    ])
      window.error({ code: 'NATIVE_ERROR', phase: 'launch', at, nativeCode });
    expect(
      window
        .errorWindow(null)
        .facts.map((fact) => fact.nativeCode)
        .filter((nativeCode) => nativeCode !== undefined),
    ).toEqual(['193', '5', '4294967295']);
  });

  it('filters timing samples by the exact selected session and generation', () => {
    const window = collector();
    window.timing('launch', 10, { sessionId: 's1', generation: 1 });
    window.timing('launch', 20, { sessionId: 's1', generation: 1 });
    window.timing('launch', 30, { sessionId: 's1', generation: 2 });
    window.timing('launch', 40, { sessionId: 's2', generation: 1 });
    window.timing('launch', 50);

    const selected = window.timingSummary({ sessionId: 's1', generation: 1 });
    expect(selected.samples).toEqual([
      { stage: 'launch', samples: 2, p50Ms: 10, p95Ms: 20 },
    ]);
    expect(selected.evicted).toBe(0);

    const global = window.timingSummary(null);
    expect(global.samples[0]?.samples).toBe(5);
  });

  it('keeps global timing evictions explicit under selection', () => {
    const window = collector();
    for (let index = 0; index < 130; index += 1) {
      window.timing('launch', index, { sessionId: 's1', generation: 1 });
    }
    window.timing('launch', 1, { sessionId: 's2', generation: 1 });
    const selected = window.timingSummary({ sessionId: 's2', generation: 1 });
    expect(selected.samples[0]?.samples).toBe(1);
    expect(selected.evicted).toBe(3);
  });

  it('uses an explicit drain flag rather than a null active status', () => {
    const notImplemented = assemble({
      sources: sources({ drainActive: drainStatus(), drainImplemented: false }),
      collector: collector(),
    });
    expect(notImplemented.drain.active).toBeNull();
    expect(notImplemented.coverage?.drain).toBe('not-implemented');

    const idleController = assemble({
      sources: sources({ drainActive: null, drainImplemented: true }),
      collector: collector(),
    });
    expect(idleController.drain.active).toBeNull();
    expect(idleController.coverage?.drain).toBe('observed');
  });

  it('projects drain leaves and does not alias source arrays', () => {
    const status = drainStatus();
    const bundle = assemble({
      sources: sources({ drainActive: status, drainImplemented: true }),
      collector: collector(),
    });
    expect(Object.keys(bundle.drain.active ?? {}).sort()).toEqual([
      'admission',
      'beganAt',
      'brokerInstance',
      'cleanup',
      'committed',
      'deadlineAt',
      'drainId',
      'onDeadline',
      'remaining',
      'requestId',
      'resultAt',
      'state',
    ]);
    status.cleanup.pending.push('op-late');
    status.remaining.operations.push('op-late');
    expect(bundle.drain.active?.cleanup.pending).toEqual([]);
    expect(bundle.drain.active?.remaining.operations).toEqual([]);
  });
});
