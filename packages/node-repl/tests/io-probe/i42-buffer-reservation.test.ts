import { randomBytes } from 'node:crypto';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join, relative, resolve } from 'node:path';
import { afterEach, expect, it } from 'vitest';
import { DurableAdmissionService } from '../../src/io/admission.js';
import type {
  AdmissionCandidate,
  AdmissionRecord,
} from '../../src/io/admission-types.js';
import { createDefaultLimits } from '../../src/io/limits.js';
import type {
  CapturePreparation,
  OutputPrepareOptions,
} from '../../src/io/output-contract.js';
import { DurableOutputStore } from '../../src/io/output/store.js';
import type { OperationStatus, Owner } from '../../src/io/types.js';

const owner: Owner = {
  hostId: 'host',
  brokerInstance: 'broker',
  sessionId: 's-11111111-1111-1111-1111-111111111111',
  generation: 1,
};
const resources: Array<{
  directory: string;
  store: DurableOutputStore;
  admission: DurableAdmissionService;
}> = [];
const request = () => `r1.${Date.now()}.${randomBytes(16).toString('hex')}`;
const evidence = (probe: string, facts: object) =>
  process.stdout.write(JSON.stringify({ probe, ...facts }) + '\n');

afterEach(async () => {
  for (const resource of resources.splice(0)) {
    await resource.store.close();
    await resource.admission.close();
    const within = relative(resolve(tmpdir()), resolve(resource.directory));
    if (within.startsWith('..') || !within.startsWith('i42-buffer-review-'))
      throw new Error('unexpected temporary owner');
    await rm(resource.directory, { recursive: true, force: true });
  }
});

async function setup() {
  const directory = await mkdtemp(join(tmpdir(), 'i42-buffer-review-'));
  const admission = await DurableAdmissionService.open({
    directory: join(directory, 'admission'),
    capacity: { slot: 4 },
  });
  const limits = createDefaultLimits();
  limits.bytes.queuedPerSession = 400_000;
  const store = await DurableOutputStore.open({
    directory: join(directory, 'output'),
    installationId: admission.installationId,
    hostId: 'host',
    brokerInstance: 'broker',
    limits,
    retryTimestamp: () => admission.retryTimestamp(),
    backend: 'node-reference',
    version: 'probe',
  });
  resources.push({ directory, store, admission });
  return { store, admission };
}

function preparation(
  id = request(),
  operationId = 'operation-' + randomBytes(4).toString('hex'),
): CapturePreparation {
  return {
    origin: {
      requestId: id,
      owner,
      workerIncarnation: null,
      streamNumber: 1,
      direction: 'out',
      kind: 'operation',
      operationId,
      name: 'stdout',
    },
    stream: {
      owner,
      workerIncarnation: null,
      operationId,
      endpointId: null,
      streamNumber: 1,
      kind: 'process-stdout',
      direction: 'out',
      media: 'bytes',
      halfClose: 'unsupported',
      finalOffset: null,
    },
    output: { capture: 'discard' },
    producerBufferedBytes: 65_536,
    maxBatchBytes: 65_536,
  };
}

const options = { internalBuffers: { perBufferBytes: [100_000] } };
function candidate(item: CapturePreparation): AdmissionCandidate {
  return {
    requestId: item.origin.requestId,
    kind: 'operation',
    canonicalHash: `sha256:${'a'.repeat(64)}`,
    owner,
    workerIncarnation: null,
    configVersion: 1,
    lookup: {
      lookupKind: 'operation',
      operation: { operationId: item.stream.operationId } as OperationStatus,
    },
    reservations: { slot: 1 },
  };
}
function expected(record: AdmissionRecord) {
  return {
    requestId: record.requestId,
    version: record.version,
    owner: record.owner,
    workerIncarnation: record.workerIncarnation,
  };
}
async function resolveRecord(
  admission: DurableAdmissionService,
  record: AdmissionRecord,
) {
  const lost = await admission.transition(expected(record), {
    kind: 'lost',
    lookup: record.lookup,
  });
  if (lost.kind !== 'committed')
    throw new Error('real lost CAS did not commit');
  const resolved = await admission.transition(expected(lost.record), {
    kind: 'resolve',
    lookup: lost.record.lookup,
  });
  if (resolved.kind !== 'committed')
    throw new Error('real resolve CAS did not commit');
  return resolved.record;
}

it('sparse capacities reject without throwing or retaining unreachable capture credits', async () => {
  const { store } = await setup();
  const item = preparation();
  let thrown: string | null = null;
  let result: ReturnType<DurableOutputStore['prepare']> | null = null;
  try {
    result = store.prepare([item], {
      internalBuffers: { perBufferBytes: new Array(1) },
    } as OutputPrepareOptions);
  } catch (error) {
    thrown = error instanceof Error ? error.message : String(error);
  }
  const after = store.prepare([item]);
  evidence('sparse-capacity', {
    thrown,
    result: result?.ok === false ? result.error.code : (result?.ok ?? null),
    captureCount: store.diagnostics().captureCount,
    retry: after.ok
      ? 'prepared'
      : {
          code: after.error.code,
          scope: after.error.scope,
          dimension: after.error.dimension,
        },
  });
  if (after.ok) after.value.rollbackUnsubmitted();
  expect(thrown).toBeNull();
  expect(result).toMatchObject({
    ok: false,
    error: { code: 'ARGUMENT_INVALID' },
  });
  expect(after.ok).toBe(true);
});

it.each([false, true])(
  'uncertain null retains credits on late retained snapshot (already resolved=%s)',
  async (alreadyResolved) => {
    const { store, admission } = await setup();
    const item = preparation();
    const prepared = store.prepare([item], options);
    if (!prepared.ok) throw new Error('setup prepare failed');
    const admitted = await admission.admitOrResolve(candidate(item));
    if (admitted.kind !== 'committed')
      throw new Error('real admission did not commit');
    // Model loss of the committed reply only. Durable state and every later CAS
    // remain the actual service's; this probe never fabricates a retained record.
    prepared.value.settleAdmission({
      kind: 'uncertain',
      record: null,
      error: {
        code: 'INTERNAL',
        phase: 'admission',
        message: 'reply unavailable',
        retryable: true,
        certainty: 'uncertain',
      },
    });
    expect(store.prepare([preparation()], options).ok).toBe(false);
    let resolution = alreadyResolved
      ? await resolveRecord(admission, admitted.record)
      : null;
    const retained = await admission.admitOrResolve(candidate(item));
    if (retained.kind !== 'retained')
      throw new Error('real retry was not retained');
    const settled = prepared.value.settleAdmission(retained);
    const competitor = store.prepare([preparation()], options);
    evidence('uncertain-retained', {
      alreadyResolved,
      durablePhase: retained.record.phase,
      durableVersion: retained.record.version,
      lifecycleResolved: retained.record.lifecycleResolvedAt !== null,
      settleOk: settled.ok,
      competitorAcceptedBeforeRelease: competitor.ok,
    });
    if (competitor.ok) competitor.value.rollbackUnsubmitted();
    resolution ??= await resolveRecord(admission, admitted.record);
    await prepared.value.closeSinks();
    const released = await prepared.value.releaseAfterResolution(resolution);
    const replay = await prepared.value.releaseAfterResolution(resolution);
    const after = store.prepare([preparation()], options);
    evidence('durable-release', {
      alreadyResolved,
      released: released.ok,
      replay: replay.ok,
      capacityAvailable: after.ok,
    });
    if (after.ok) after.value.rollbackUnsubmitted();
    expect(competitor.ok).toBe(false);
    expect(released.ok).toBe(true);
    expect(replay.ok).toBe(true);
    expect(after.ok).toBe(true);
  },
);

it('resolution keeps the adopted lookup resource identity across real lifecycle CAS', async () => {
  const { store, admission } = await setup();
  const item = preparation();
  const prepared = store.prepare([item], options);
  if (!prepared.ok) throw new Error('setup prepare failed');
  const admitted = await admission.admitOrResolve(candidate(item));
  if (admitted.kind !== 'committed')
    throw new Error('real admission did not commit');
  prepared.value.settleAdmission({
    kind: 'uncertain',
    record: null,
    error: {
      code: 'INTERNAL',
      phase: 'admission',
      message: 'reply unavailable',
      retryable: true,
      certainty: 'uncertain',
    },
  });
  const retained = await admission.admitOrResolve(candidate(item));
  if (retained.kind !== 'retained')
    throw new Error('real retry was not retained');
  expect(prepared.value.settleAdmission(retained).ok).toBe(true);
  const changedLookup: AdmissionCandidate['lookup'] = {
    lookupKind: 'operation',
    operation: { operationId: 'other-resource' } as OperationStatus,
  };
  const lost = await admission.transition(expected(retained.record), {
    kind: 'lost',
    lookup: changedLookup,
  });
  if (lost.kind !== 'committed')
    throw new Error('real lost CAS did not commit');
  const resolved = await admission.transition(expected(lost.record), {
    kind: 'resolve',
    lookup: changedLookup,
  });
  if (resolved.kind !== 'committed')
    throw new Error('real resolve CAS did not commit');
  await prepared.value.closeSinks();
  const released = await prepared.value.releaseAfterResolution(resolved.record);
  const competitor = store.prepare([preparation()], options);
  evidence('resolution-resource-identity', {
    durableVersion: resolved.record.version,
    lookupChanged: true,
    releaseAccepted: released.ok,
    competitorAccepted: competitor.ok,
  });
  if (competitor.ok) competitor.value.rollbackUnsubmitted();
  expect(released).toMatchObject({
    ok: false,
    error: { code: 'REQUEST_CONFLICT' },
  });
  expect(competitor.ok).toBe(false);
});
