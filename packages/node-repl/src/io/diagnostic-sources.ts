/**
 * @license
 * SPDX-License-Identifier: Apache-2.0
 */

/**
 * Composition of the real diagnostics providers into the assembler's source
 * ports. Providers are passed in already constructed; this module only reads
 * their cached scalar snapshots and never starts, reconciles, expires, releases
 * or reads artifact bytes.
 *
 * The native observation provider is required, so every bundle can describe the
 * native partition. An observation that cannot be decided is reported as
 * unavailable with its reason, never substituted with zeros.
 */

import type { AdmissionDiagnostics } from './admission.js';
import type {
  DiagnosticArtifactsObservation,
  DiagnosticSources,
} from './diagnostics.js';
import type { OutputDiagnosticSnapshot } from './output-contract.js';
import type {
  BackendDescriptor,
  DrainStatus,
  OperationError,
  SessionDescriptor,
} from './types.js';
import type { NativeDiagnosticSummaryResult } from './native-diagnostic-summary.js';

export interface DiagnosticProviderOptions {
  readonly identity: {
    readonly hostId: string;
    readonly brokerInstance: string;
    readonly protocolVersion: string;
  };
  readonly backend: BackendDescriptor;
  readonly limits: {
    readonly paginationMax: number;
    readonly resultMaxBytes: number;
    readonly drainMaxRecords: number;
  };
  readonly admission: { diagnostics(): AdmissionDiagnostics };
  readonly registry: {
    diagnosticSnapshot(
      selector: {
        readonly sessionId: string;
        readonly generation: number;
      } | null,
      rowLimit: number,
    ): {
      readonly total: number;
      readonly rows: ReadonlyArray<{
        readonly sessionId: string;
        readonly generation: number;
        readonly state: 'open' | 'expired' | 'closed';
        readonly activeJobs: number;
        readonly queuedEvaluations: number;
        readonly expiresAt: string | null;
      }>;
    };
    validateManagedHandle(
      handle: string,
    ):
      | { readonly ok: true; readonly result: SessionDescriptor }
      | { readonly ok: false; readonly error: OperationError };
    diagnosticCapacity(
      selector: {
        readonly sessionId: string;
        readonly generation: number;
      } | null,
    ): ReadonlyArray<{
      readonly name: string;
      readonly used: number;
      readonly limit: number;
      readonly scope: 'session';
    }>;
  };
  readonly output: { diagnosticSnapshot?(): OutputDiagnosticSnapshot };
  /** Required: there is no honest zero for workers or pending native cleanup. */
  readonly native: (
    selector: {
      readonly sessionId: string;
      readonly generation: number;
    } | null,
  ) => NativeDiagnosticSummaryResult;
  /** Absent until a drain controller exists; retained records still count. */
  readonly drain?: {
    readonly implemented: boolean;
    readonly active: DrainStatus | null;
    /** Dedicated namespace is disjoint from legacy ordinary drain records. */
    readonly retained?: number;
  };
  readonly nowIso: () => string;
  /**
   * Byte accounting by layer and the configured control-queue bound. Absent
   * means the layer rows are not reported.
   */
  readonly layers?: {
    readonly limits: {
      readonly queuedGlobal: number;
      readonly controlQueueMaxBytes: number;
      readonly controlPriorityReserveBytes: number;
    };
    /** Broker transport bytes held for live workers, plus the bytes the
     * workers report holding themselves. */
    readonly workerTransport: () => {
      readonly inbound: number;
      readonly outboundData: number;
      readonly outboundControl: number;
      readonly workerBuffered?: number;
    };
    /** Bytes held by managed-I/O requests crossing the kernel bridge. */
    readonly kernelBridge: () => number;
  };
}

/**
 * Layer and memory rows. `bytes.queuedByLayer.*` split the reserved windows the
 * broker process charges by where they sit: the output capture ledger
 * (broker), the worker transport buffers (worker), and managed-I/O requests in
 * the kernel bridge (kernelBridge). Each row is a reservation, so it bounds the
 * bytes that layer can hold rather than measuring occupancy. Each layer keeps
 * its own physical copy, so `memory.physicalCopyBytes` is the sum of those
 * reserved windows and the reserved upper bound on physical copies; it may
 * exceed the logical cap (transport.md: physical copies are counted
 * separately). The native workers' internal buffers are outside this process
 * and not included.
 */
const LAYER_DIMENSIONS = [
  'bytes.queuedByLayer.broker',
  'bytes.queuedByLayer.worker',
  'bytes.queuedByLayer.kernelBridge',
  'memory.physicalCopyBytes',
  'control.queuedBytes',
  'control.priorityReserveBytes',
] as const;

const OUTPUT_DIMENSIONS = [
  'bytes.queuedGlobal',
  'gaps.residentBytesGlobal',
  'timing.residentBytesGlobal',
  'gaps.diskBytesGlobal',
  'timing.bytesPerInstallation',
] as const;

export function createDiagnosticSources(
  options: DiagnosticProviderOptions,
): DiagnosticSources {
  const { admission, registry, output, native } = options;

  return {
    limits: {
      paginationMax: options.limits.paginationMax,
      resultMaxBytes: options.limits.resultMaxBytes,
    },
    identity: () => ({
      hostId: options.identity.hostId,
      brokerInstance: options.identity.brokerInstance,
      protocolVersion: options.identity.protocolVersion,
    }),
    describeBackend: () => options.backend,
    sessions: (selector, rowLimit) => {
      const snapshot = registry.diagnosticSnapshot(selector, rowLimit);
      return { rows: snapshot.rows, total: snapshot.total };
    },
    capacity: (selector) => {
      const unavailable: string[] = [];
      const seen = new Set<string>();
      const rows: Array<{
        name: string;
        used: number;
        limit: number;
        scope: 'session' | 'global';
      }> = [];

      const push = (row: {
        name: string;
        used: number;
        limit: number;
        scope: 'session' | 'global';
      }) => {
        const key = `${row.scope}:${row.name}`;
        if (seen.has(key)) return;
        seen.add(key);
        rows.push({
          name: row.name,
          used: row.used,
          limit: row.limit,
          scope: row.scope,
        });
      };

      const admissionView = admission.diagnostics();
      for (const [name, limit] of Object.entries(admissionView.capacity)) {
        push({
          name,
          used: admissionView.reservations[name] ?? 0,
          limit,
          scope: 'global',
        });
      }

      const snapshot = output.diagnosticSnapshot;
      if (snapshot === undefined) {
        unavailable.push(...OUTPUT_DIMENSIONS);
      } else {
        for (const dimension of snapshot.call(output).dimensions) {
          push({
            name: dimension.name,
            used: dimension.used,
            limit: dimension.limit,
            scope: 'global',
          });
        }
      }

      const layers = options.layers;
      if (layers !== undefined) {
        const broker =
          rows.find(
            (row) =>
              row.name === 'bytes.queuedGlobal' && row.scope === 'global',
          )?.used ?? 0;
        const transport = layers.workerTransport();
        const worker =
          transport.inbound +
          transport.outboundData +
          transport.outboundControl +
          (transport.workerBuffered ?? 0);
        const kernelBridge = layers.kernelBridge();
        const queuedGlobal = layers.limits.queuedGlobal;
        push({
          name: 'bytes.queuedByLayer.broker',
          used: broker,
          limit: queuedGlobal,
          scope: 'global',
        });
        push({
          name: 'bytes.queuedByLayer.worker',
          used: worker,
          limit: queuedGlobal,
          scope: 'global',
        });
        push({
          name: 'bytes.queuedByLayer.kernelBridge',
          used: kernelBridge,
          limit: queuedGlobal,
          scope: 'global',
        });
        push({
          name: 'memory.physicalCopyBytes',
          used: broker + worker + kernelBridge,
          limit: queuedGlobal,
          scope: 'global',
        });
        const queueMax = layers.limits.controlQueueMaxBytes;
        const reserve = layers.limits.controlPriorityReserveBytes;
        push({
          name: 'control.queuedBytes',
          used: transport.outboundControl,
          limit: queueMax,
          scope: 'global',
        });
        push({
          name: 'control.priorityReserveBytes',
          used: Math.max(0, transport.outboundControl - (queueMax - reserve)),
          limit: reserve,
          scope: 'global',
        });
      }

      if (selector !== null) {
        for (const row of registry.diagnosticCapacity(selector)) push(row);
      }

      return { rows, unavailable };
    },
    records: () => {
      const view = admission.diagnostics();
      return {
        admissions: view.admissions,
        pinned: view.pinned,
        cap: view.cap,
        pending: view.pendingWrites,
      };
    },
    drain: () => ({
      active:
        options.drain?.implemented === true
          ? (options.drain.active ?? null)
          : null,
      retained:
        admission.diagnostics().drainRetained + (options.drain?.retained ?? 0),
      cap: options.limits.drainMaxRecords,
      implemented: options.drain?.implemented === true,
    }),
    artifacts: (): DiagnosticArtifactsObservation => {
      const snapshot = output.diagnosticSnapshot;
      if (snapshot === undefined)
        return { available: false, reason: 'not-instrumented' };
      const view = snapshot.call(output);
      return {
        available: true,
        value: {
          count: view.artifactCount,
          reservedBytes: view.quotaUsed,
          quotaBytes: view.quotaLimit,
          oldestExpiresAt: view.oldestExpiresAt,
          recovery: view.recoveryComplete ? 'complete' : 'recovery-incomplete',
        },
      };
    },
    nativeObservation: (selector) => native(selector),
    resolveSession: (handle) => {
      // Provider composition stays out of the handle fence: the registry owner
      // supplies the pure current-generation validation in its own adapter.
      if (typeof handle !== 'string' || handle.length === 0) {
        return {
          ok: false,
          error: {
            code: 'ARGUMENT_INVALID',
            phase: 'lookup',
            message: 'a session handle must be a non-empty string',
            retryable: false,
            certainty: 'proved',
          },
        };
      }
      const validated = registry.validateManagedHandle(handle);
      if (!validated.ok) return { ok: false, error: validated.error };
      return {
        ok: true,
        selector: {
          sessionId: validated.result.sessionId,
          generation: validated.result.generation,
        },
        descriptor: validated.result,
      };
    },
    nowIso: () => options.nowIso(),
  };
}

export { LAYER_DIMENSIONS, OUTPUT_DIMENSIONS };
