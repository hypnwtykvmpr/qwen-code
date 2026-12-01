import { descriptorHandle, withSessionHandle } from '../sessions/handles.js';
// @vitest-environment node
import { mkdtemp, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import path from 'node:path';

import { afterEach, describe, expect, it } from 'vitest';

import type { AdmissionDecision, AdmissionRecord } from './admission-types.js';
import type {
  EndpointBinding,
  EndpointIdentityBackend,
} from './endpoint-contract.js';
import { createCopyOperationBroker } from './copy-broker.js';
import type { CopyBrokerServices } from './copy.js';
import { createNodeFileEndpointBackend } from './file-backend.js';
import { createDefaultLimits } from './limits.js';
import { ManagedOperationBroker } from './operations.js';
import type { OperationBrokerServices, OperationLease } from './operations.js';
import type { Owner, SessionDescriptor } from './types.js';

const dirs: string[] = [];
const copyRequestId = 'r1.1000.' + 'a'.repeat(32);
const limits = createDefaultLimits();
const owner: Owner = {
  hostId: 'h',
  brokerInstance: 'b',
  sessionId: 's-00000000-0000-0000-0000-000000000000',
  generation: 1,
};

const session = descriptorHandle({
  hostId: owner.hostId,
  brokerInstance: owner.brokerInstance,
  sessionId: 's-00000000-0000-0000-0000-000000000000',
  generation: owner.generation,
});
const other = descriptorHandle({
  hostId: owner.hostId,
  brokerInstance: owner.brokerInstance,
  sessionId: 's-22222222-2222-2222-2222-222222222222',
  generation: owner.generation,
});

afterEach(async () => {
  for (const directory of dirs.splice(0)) {
    await rm(directory, { recursive: true, force: true });
  }
});

async function tempDir(): Promise<string> {
  const directory = await mkdtemp(
    path.join(tmpdir(), 'node-repl-copy-routing-'),
  );
  dirs.push(directory);
  return directory;
}

function record(version: number): AdmissionRecord {
  return {
    requestId: copyRequestId,
    kind: 'operation',
    canonicalHash: 'hash',
    owner: { ...owner },
    workerIncarnation: null,
    configVersion: 1,
    lookup: { lookupKind: 'operation', operation: {} as never },
    reservations: {},
    version,
    phase: version > 1 ? 'started' : 'admitted',
    requestIdTimestamp: 1_000,
    admittedAt: 1_000,
    lifecycleResolvedAt: null,
    reservationsReleased: false,
  };
}

function buildBroker(directory: string): {
  broker: ManagedOperationBroker;
  released: { count: number };
} {
  const identity: EndpointIdentityBackend = {
    clock: () => ({
      capability: { kind: 'monotonic', suspendAware: true },
      nowMs: () => performance.now(),
    }),
    open: async (): Promise<EndpointBinding> => ({
      workerIncarnation: 'w',
      streamNumber: 1,
    }),
    release: async () => true,
  } as EndpointIdentityBackend;
  const descriptor = (handle: string): SessionDescriptor | null => {
    if (handle !== session && handle !== other) return null;
    return withSessionHandle({
      hostId: owner.hostId,
      brokerInstance: owner.brokerInstance,
      sessionId:
        handle === other
          ? 's-22222222-2222-2222-2222-222222222222'
          : 's-00000000-0000-0000-0000-000000000000',
      generation: 1,
      label: null,
      cwd: directory,
      envBaselineId: 'env',
      configVersion: 1,
      state: 'open',
      backend: {
        kind: 'node-reference',
        version: '1',
        protocolVersion: '1',
        detail: null,
      } as never,
      capabilities: {} as never,
      limits,
      activeJobs: 0,
      usage: {
        processes: 0,
        streams: 0,
        listeners: 0,
        ptys: 0,
        bytes: 0,
        artifacts: 0,
      } as never,
      protocolVersion: '1',
      createdAt: new Date().toISOString(),
      lastActivityAt: new Date().toISOString(),
      expiresAt: null,
    });
  };
  const released = { count: 0 };
  const lease: OperationLease = {
    operationId: 'op.lease',
    requestId: copyRequestId,
    capture: {
      owner: { ...owner },
      configVersion: 1,
      cwd: directory,
      env: {},
      limits,
    },
    signal: new AbortController().signal,
    admit: async (): Promise<AdmissionDecision> => ({
      kind: 'committed',
      record: record(1),
      startToken: 't',
    }),
    dispatch: async () => ({ kind: 'committed', record: record(2) }),
    assertLaunchable: () => undefined,
    releaseAdmission: () => undefined,
    rollbackUnsubmitted: () => undefined,
    releaseAfterResolution: () => {
      released.count += 1;
    },
  };
  const registry = {
    describe: descriptor,
    captureManagedConfiguration: () => ({
      ok: true as const,
      result: {
        owner: { ...owner },
        configVersion: 1,
        cwd: directory,
        env: {},
        limits,
      },
    }),
    acquireManagedOperation: async () => ({ ok: true as const, result: lease }),
  };
  const admission = {
    installationId: 'installation',
    retryTimestamp: () => Date.now(),
    admitOrResolve: async (): Promise<AdmissionDecision> => ({
      kind: 'committed',
      record: record(1),
      startToken: 't',
    }),
    lookup: async () => null,
    transition: async () => ({ kind: 'committed' as const, record: record(3) }),
    recover: async () => ({ retryTimestamp: 0, records: [], reservations: {} }),
    expire: async () => 0,
    close: async () => undefined,
  };
  const copyServices: CopyBrokerServices = {
    registry,
    admission,
    endpoints: null,
    files: createNodeFileEndpointBackend({ nowMs: () => performance.now() }),
    identity,
  };
  const services = {
    registry,
    admission,
    output: {} as never,
    backend: null,
    copy: createCopyOperationBroker(copyServices),
    endpoints: null,
  } as unknown as OperationBrokerServices;
  return { broker: new ManagedOperationBroker(services), released };
}

const spec = {
  kind: 'copy' as const,
  source: { path: 'input.bin' },
  sink: { path: 'out.bin' },
};

describe('ManagedOperationBroker copy routing', () => {
  it('delegates run and answers a retained identical retry from the live copy entry', async () => {
    const directory = await tempDir();
    await writeFile(path.join(directory, 'input.bin'), 'routed');
    const { broker } = buildBroker(directory);

    const first = await broker.run({
      session,
      requestId: copyRequestId,
      spec,
    });
    expect(first.ok).toBe(true);
    if (!first.ok) return;
    const operation = first.value.operation.operationId;

    const retry = await broker.run({
      session,
      requestId: copyRequestId,
      spec,
    });
    expect(retry.ok).toBe(true);
    if (!retry.ok) return;
    expect(retry.value.operation.operationId).toBe(operation);

    const conflicting = await broker.run({
      session,
      requestId: copyRequestId,
      spec: { ...spec, sink: { path: 'other.bin' } },
    });
    expect(conflicting.ok).toBe(false);
    if (conflicting.ok) return;
    expect(conflicting.error.code).toBe('REQUEST_CONFLICT');

    await broker.dispose();
  });

  it('routes status, wait, extensions, list and cancellation to the copy broker', async () => {
    const directory = await tempDir();
    await writeFile(path.join(directory, 'input.bin'), 'routed');
    const { broker } = buildBroker(directory);
    const first = await broker.run({
      session,
      requestId: copyRequestId,
      spec,
    });
    expect(first.ok).toBe(true);
    if (!first.ok) return;
    const operation = first.value.operation.operationId;

    const status = broker.status({ session, operation });
    expect(status.ok).toBe(true);
    if (!status.ok) return;
    expect(status.value.operationId).toBe(operation);

    const foreign = broker.status({ session: other, operation });
    expect(foreign.ok).toBe(false);
    if (foreign.ok) return;
    expect(foreign.error.code).toBe('OPERATION_UNKNOWN');

    const waited = await broker.wait({
      session,
      operation,
      maxWaitMs: 5,
    });
    expect(waited.ok).toBe(true);

    const extended = await broker.extendDeadline({
      session,
      operation,
      totalMsFromAdmission: 60_000,
    });
    if (!extended.ok) {
      expect(extended.error.code).not.toBe('OPERATION_UNKNOWN');
    }

    const listed = broker.list({ session });
    expect(listed.ok).toBe(true);
    if (!listed.ok) return;
    expect(listed.value.operations.map((item) => item.operationId)).toContain(
      operation,
    );

    const foreignList = broker.list({ session: other });
    expect(foreignList.ok).toBe(true);
    if (!foreignList.ok) return;
    expect(foreignList.value.operations).toEqual([]);

    const cancelled = await broker.cancel({ session, operation });
    expect(cancelled.ok).toBe(true);
    if (!cancelled.ok) return;
    expect(cancelled.value.requested).toBe(true);

    const disposed = await broker.dispose();
    expect(Array.isArray(disposed.pending)).toBe(true);
  });
});
