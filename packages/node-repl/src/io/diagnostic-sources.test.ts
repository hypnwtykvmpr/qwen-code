/**
 * @license
 * SPDX-License-Identifier: Apache-2.0
 */

import { describe, expect, it } from 'vitest';

import type { AdmissionDiagnostics } from './admission.js';
import {
  assembleDiagnosticBundle,
  DiagnosticCollector,
} from './diagnostics.js';
import { diagnose } from './diagnostic-tools.js';
import {
  createDiagnosticSources,
  OUTPUT_DIMENSIONS,
  type DiagnosticProviderOptions,
} from './diagnostic-sources.js';
import type { OutputDiagnosticSnapshot } from './output-contract.js';
import type { BackendDescriptor, SessionDescriptor } from './types.js';

const backend: BackendDescriptor = {
  broker: { kind: 'typescript', version: '0.0.0-test' },
  kernel: { kind: 'node-persistent', nodeVersion: 'v0-test' },
  native: {
    kind: 'rust',
    version: '1.0',
    workerIncarnation: null,
    cleanupScope: 'job',
  },
};

function admission(overrides: Partial<AdmissionDiagnostics> = {}): {
  diagnostics(): AdmissionDiagnostics;
} {
  return {
    diagnostics: () => ({
      admissions: 4,
      pinned: 2,
      cap: 128,
      drainRetained: 3,
      pendingWrites: 1,
      reservations: { records: 2, 'operations.activeGlobal': 1 },
      capacity: { records: 128, 'operations.activeGlobal': 8 },
      ...overrides,
    }),
  };
}

function output(withSnapshot = true): {
  diagnosticSnapshot?(): OutputDiagnosticSnapshot;
} {
  const snapshot: OutputDiagnosticSnapshot = {
    artifactCount: 5,
    oldestExpiresAt: '2026-01-02T00:00:00.000Z',
    quotaUsed: 900,
    quotaLimit: 1000,
    recoveryComplete: false,
    orphanEvidence: 0,
    captureCount: 2,
    closed: false,
    dimensions: [
      { name: 'bytes.queuedGlobal', used: 10, limit: 100, scope: 'global' },
      { name: 'gaps.diskBytesGlobal', used: 20, limit: 200, scope: 'global' },
    ],
  };
  return withSnapshot ? { diagnosticSnapshot: () => snapshot } : {};
}

function registry(): DiagnosticProviderOptions['registry'] {
  return {
    diagnosticSnapshot: (selector, rowLimit) => ({
      total: 5,
      rows: Array.from({ length: Math.min(5, rowLimit) }, (_, index) => ({
        sessionId: selector === null ? `s-${index}` : selector.sessionId,
        generation: selector === null ? 1 : selector.generation,
        state: 'open' as const,
        activeJobs: 1,
        queuedEvaluations: 0,
        expiresAt: '2026-01-01T00:05:00.000Z',
      })),
    }),
    diagnosticCapacity: (selector) =>
      selector === null
        ? []
        : [
            {
              name: 'operations.activePerSession',
              used: 1,
              limit: 4,
              scope: 'session' as const,
            },
          ],
    validateManagedHandle: (handle) => {
      if (handle === 'good') {
        const descriptor = {
          sessionId: 's-1',
          generation: 2,
          state: 'closed',
          hostId: 'h',
          brokerInstance: 'b',
          expiresAt: null,
        } as unknown as SessionDescriptor;
        return { ok: true, result: descriptor };
      }
      return {
        ok: false,
        error: {
          code: 'SESSION_GENERATION_STALE',
          phase: 'lookup',
          message: 'stale',
          retryable: false,
        },
      };
    },
  };
}

function options(
  overrides: Partial<DiagnosticProviderOptions> = {},
): DiagnosticProviderOptions {
  return {
    identity: { hostId: 'h', brokerInstance: 'b', protocolVersion: '1.0' },
    backend,
    limits: {
      paginationMax: 32,
      resultMaxBytes: 1_000_000,
      drainMaxRecords: 4,
    },
    admission: admission(),
    registry: registry(),
    output: output(),
    native: () => ({
      available: true as const,
      value: {
        workers: { total: 1, incarnation: 'single' },
        workerIncarnation: 'inc-1',
        cleanupScope: 'job',
        cleanupPending: 1,
        stuckCleanup: [{ operationId: 'op-1', ageMs: 5000 }],
        stuckTotal: 1,
        endpointPending: 0,
        workerPending: 1,
      },
    }),
    nowIso: () => '2026-01-01T00:00:00.000Z',
    ...overrides,
  };
}

describe('diagnostic source composition', () => {
  it('maps admission, registry and output scalars without inventing values', () => {
    const sources = createDiagnosticSources(options());
    expect(sources.records()).toEqual({
      admissions: 4,
      pinned: 2,
      cap: 128,
      pending: 1,
    });
    expect(sources.drain()).toEqual({
      active: null,
      retained: 3,
      cap: 4,
      implemented: false,
    });
    expect(sources.artifacts()).toEqual({
      available: true,
      value: {
        count: 5,
        reservedBytes: 900,
        quotaBytes: 1000,
        oldestExpiresAt: '2026-01-02T00:00:00.000Z',
        recovery: 'recovery-incomplete',
      },
    });
  });

  it('passes the row limit through to the registry and keeps its total', () => {
    const sources = createDiagnosticSources(options());
    const snapshot = sources.sessions(null, 2);
    expect(snapshot.rows).toHaveLength(2);
    expect(snapshot.total).toBe(5);
  });

  it('merges global and session capacity once per name and scope', () => {
    const sources = createDiagnosticSources(options());
    const unfiltered = sources.capacity(null);
    expect(unfiltered.rows.map((row) => row.name)).toEqual([
      'records',
      'operations.activeGlobal',
      'bytes.queuedGlobal',
      'gaps.diskBytesGlobal',
    ]);
    expect(unfiltered.unavailable).toEqual([]);

    const filtered = sources.capacity({ sessionId: 's-1', generation: 2 });
    expect(filtered.rows.map((row) => `${row.scope}:${row.name}`)).toContain(
      'session:operations.activePerSession',
    );
  });

  it('reports missing output diagnostics as unavailable dimensions and unavailable artifact numbers', () => {
    const sources = createDiagnosticSources(options({ output: output(false) }));
    expect(sources.capacity(null).unavailable).toEqual([...OUTPUT_DIMENSIONS]);
    expect(sources.artifacts()).toEqual({
      available: false,
      reason: 'not-instrumented',
    });
  });

  it('reports mandatory output unavailability as null artifact numbers with the closed-session context', async () => {
    const sources = createDiagnosticSources(options({ output: output(false) }));
    const result = await diagnose(
      {
        sources,
        collector: new DiagnosticCollector({
          nowIso: () => '2026-01-01T00:00:00.000Z',
        }),
      },
      { session: 'good' },
    );
    expect(result).toMatchObject({
      ok: true,
      result: {
        artifacts: {
          count: null,
          reservedBytes: null,
          quotaBytes: null,
          oldestExpiresAt: null,
        },
        coverage: { artifacts: null },
      },
      response: {
        session: {
          state: 'closed',
          owner: { sessionId: 's-1', generation: 2 },
        },
      },
    });
  });

  it('resolves a handle through the registry current-generation validator', () => {
    const sources = createDiagnosticSources(options());
    const good = sources.resolveSession('good');
    expect(good.ok).toBe(true);
    if (!good.ok) return;
    expect(good.selector).toEqual({ sessionId: 's-1', generation: 2 });
    expect(good.descriptor.state).toBe('closed');

    const bad = sources.resolveSession('bad');
    expect(bad.ok).toBe(false);
    if (bad.ok) return;
    expect(bad.error.code).toBe('SESSION_GENERATION_STALE');

    const empty = sources.resolveSession('');
    expect(empty.ok).toBe(false);
    if (empty.ok) return;
    expect(empty.error.code).toBe('ARGUMENT_INVALID');
  });

  it('assembles through the real provider shapes with honest coverage', () => {
    const sources = createDiagnosticSources(options());
    const collector = new DiagnosticCollector({
      nowIso: () => '2026-01-01T00:00:00.000Z',
    });
    const bundle = assembleDiagnosticBundle({
      sources,
      collector,
      selector: null,
      rowBound: 4,
      generatedAt: '2026-01-01T00:00:01.000Z',
    });
    expect(bundle.sessions).toHaveLength(4);
    expect(bundle.coverage?.sessions).toEqual({ total: 5, omitted: 1 });
    expect(bundle.coverage?.drain).toBe('not-implemented');
    expect(bundle.drain.active).toBeNull();
    expect(bundle.records).toEqual({ admissions: 4, pinned: 2, cap: 128 });
    expect(bundle.coverage?.admissionPending).toBe(1);
    expect(bundle.native.workerIncarnation).toBe('inc-1');
    expect(bundle.coverage?.artifacts).toBe('recovery-incomplete');
  });

  it('requires a native provider at the type level and uses it verbatim', () => {
    const sources = createDiagnosticSources(
      options({
        native: () => ({
          available: true as const,
          value: {
            workers: { total: 0, incarnation: 'none' },
            workerIncarnation: null,
            cleanupScope: null,
            cleanupPending: 0,
            stuckCleanup: [],
            stuckTotal: 0,
            endpointPending: 0,
            workerPending: 0,
          },
        }),
      }),
    );
    const native = sources.nativeObservation(null);
    expect(native.available).toBe(true);
    if (!native.available) return;
    expect(native.value.workers.incarnation).toBe('none');
    expect(native.value.workerIncarnation).toBeNull();
  });
});
