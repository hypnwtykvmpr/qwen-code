import { spawnSync } from 'node:child_process';
import { createHash } from 'node:crypto';
import {
  cp,
  mkdir,
  link,
  mkdtemp,
  readFile,
  readdir,
  rename,
  rm,
  rmdir,
  stat,
  symlink,
  writeFile,
} from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { fileURLToPath } from 'node:url';

import { afterEach, describe, expect, it, vi } from 'vitest';

const readCloseFault = vi.hoisted(() => ({ enabled: false, remaining: 0 }));
const metadataCloseFault = vi.hoisted(() => ({ enabled: false, remaining: 0 }));
const optionalReadFault = vi.hoisted(() => ({
  suffix: '',
  code: null as string | null,
}));
const optionalRemoveFault = vi.hoisted(() => ({ suffix: '', enabled: false }));
const dataWriteFault = vi.hoisted(() => ({ enabled: false, remaining: 0 }));
vi.mock('node:fs/promises', async (importOriginal) => {
  const actual = await importOriginal<typeof import('node:fs/promises')>();
  return {
    ...actual,
    rm: async (...args: Parameters<typeof actual.rm>) => {
      if (
        optionalRemoveFault.enabled &&
        String(args[0]).endsWith(optionalRemoveFault.suffix)
      )
        throw Object.assign(new Error('retained orphan sidecar'), {
          code: 'EACCES',
        });
      return actual.rm(...args);
    },
    stat: async (...args: Parameters<typeof actual.stat>) => {
      if (
        optionalReadFault.code !== null &&
        String(args[0]).endsWith(optionalReadFault.suffix)
      )
        throw Object.assign(new Error(`private-stat:${String(args[0])}`), {
          code: optionalReadFault.code,
        });
      return actual.stat(...args);
    },
    opendir: async (...args: Parameters<typeof actual.opendir>) => {
      if (
        optionalReadFault.code !== null &&
        String(args[0]).endsWith(optionalReadFault.suffix)
      )
        throw Object.assign(new Error(`private-directory:${String(args[0])}`), {
          code: optionalReadFault.code,
        });
      return actual.opendir(...args);
    },
    open: async (...args: Parameters<typeof actual.open>) => {
      const handle = await actual.open(...args);
      const fault =
        metadataCloseFault.enabled &&
        String(args[0]).endsWith('.manifest.json.tmp')
          ? metadataCloseFault
          : readCloseFault.enabled && args[1] === 'r'
            ? readCloseFault
            : null;
      if (
        String(args[0]).endsWith('.partial') ||
        String(args[0]).endsWith('.bin')
      ) {
        const write = handle.write.bind(handle) as unknown as (
          ...writeArgs: unknown[]
        ) => Promise<unknown>;
        // The fault is read at call time so a probe can arm it after the data
        // handle was opened by the first write.
        handle.write = (async (...writeArgs: unknown[]) => {
          if (dataWriteFault.enabled && dataWriteFault.remaining > 0) {
            dataWriteFault.remaining -= 1;
            throw Object.assign(new Error('injected disk full'), {
              code: 'ENOSPC',
            });
          }
          return write(...writeArgs);
        }) as typeof handle.write;
      }
      if (fault !== null) {
        const close = handle.close.bind(handle);
        handle.close = async () => {
          if (fault.remaining > 0) {
            fault.remaining -= 1;
            throw new Error(
              fault === metadataCloseFault
                ? 'injected metadata close failure'
                : 'injected capture read close failure',
            );
          }
          await close();
        };
      }
      return handle;
    },
  };
});

import type {
  AdmissionDecision,
  AdmissionRecord,
  TransitionDecision,
} from '../admission-types.js';
import type { DiagnosticErrorFact } from '../diagnostics.js';
import { createDefaultLimits } from '../limits.js';
import { ArtifactQuota } from '../artifacts/quota.js';
import type {
  ArtifactOrigin,
  LimitSet,
  OutputSpec,
  Owner,
  StreamRef,
} from '../types.js';
import type {
  CapturePreparation,
  OutputCapture,
  OutputReservation,
  OutputStore,
  OutputStoreContext,
} from '../output-contract.js';
import { DurableOutputStore } from './store.js';
import type { OutputStoreProbes } from './store.js';

const directories: string[] = [];
const stores: OutputStore[] = [];

afterEach(async () => {
  readCloseFault.enabled = false;
  readCloseFault.remaining = 0;
  metadataCloseFault.enabled = false;
  metadataCloseFault.remaining = 0;
  optionalReadFault.code = null;
  optionalRemoveFault.enabled = false;
  dataWriteFault.enabled = false;
  dataWriteFault.remaining = 0;
  for (const store of stores.splice(0)) {
    await store.close().catch(() => undefined);
  }
  for (const directory of directories.splice(0)) {
    await rm(directory, { recursive: true, force: true }).catch(
      () => undefined,
    );
  }
});

async function openStore(
  ctx: OutputStoreContext,
  probes?: OutputStoreProbes,
): Promise<OutputStore> {
  // Unit cases drive expireArtifacts() themselves; the background retention
  // sweep is opted into explicitly where a case asserts production reclaim.
  const store = await DurableOutputStore.open(ctx, {
    retentionSweepMs: null,
    ...probes,
  });
  stores.push(store);
  return store;
}

async function temporaryDirectory(): Promise<string> {
  const directory = await mkdtemp(join(tmpdir(), 'node-repl-io-'));
  directories.push(directory);
  return directory;
}

const owner: Owner = {
  hostId: 'host',
  brokerInstance: 'broker',
  sessionId: 'session',
  generation: 1,
};

function canonicalRequestId(seed: string): string {
  const hex = createHash('sha-256').update(seed).digest('hex').slice(0, 32);
  const stamp = 1_700_000_000_000 + parseInt(hex.slice(24), 16);
  return `r1.${stamp}.${hex}`;
}

function limitsWith(
  overrides: {
    artifacts?: Partial<LimitSet['artifacts']>;
    records?: Partial<LimitSet['records']>;
    bytes?: Partial<LimitSet['bytes']>;
    timing?: Partial<LimitSet['timing']>;
    gaps?: Partial<LimitSet['gaps']>;
    cancellation?: Partial<LimitSet['cancellation']>;
  } = {},
): LimitSet {
  const base = createDefaultLimits();
  return {
    ...base,
    artifacts: { ...base.artifacts, ...overrides.artifacts },
    records: { ...base.records, ...overrides.records },
    bytes: { ...base.bytes, ...overrides.bytes },
    timing: { ...base.timing, ...overrides.timing },
    gaps: { ...base.gaps, ...overrides.gaps },
    cancellation: { ...base.cancellation, ...overrides.cancellation },
  };
}

let clock = 1_000_000;

function context(directory: string, limits: LimitSet) {
  return {
    directory,
    installationId: 'installation',
    hostId: 'host',
    brokerInstance: 'broker',
    limits,
    retryTimestamp: () => clock,
    backend: 'node-reference' as const,
    version: 'test',
  };
}

function admissionRecord(input: {
  requestId: string;
  operationId: string;
  phase: AdmissionRecord['phase'];
  version: number;
  resolvedAt?: number;
}): AdmissionRecord {
  return {
    requestId: canonicalRequestId(input.requestId),
    kind: 'operation',
    canonicalHash: 'hash',
    owner,
    workerIncarnation: null,
    configVersion: 1,
    lookup: {
      lookupKind: 'operation',
      operation: {
        version: input.version,
        owner,
        workerIncarnation: null,
        operationId: input.operationId,
        requestId: canonicalRequestId(input.requestId),
        lifetime: 'session',
        state: input.phase === 'admitted' ? 'starting' : 'draining',
        terminal:
          input.phase === 'lost'
            ? 'lost'
            : input.phase === 'terminal'
              ? 'succeeded'
              : null,
        terminalCause: null,
        secondaryErrors: [],
        cleanupComplete: input.resolvedAt !== undefined,
        cleanupPredicates: null,
        milestones: {
          processExitAt: null,
          treeExitAt: null,
          outputEofAt: { stdout: null, stderr: null },
        },
        cleanupScope: 'job',
        cleanupCertainty:
          input.resolvedAt === undefined ? 'uncertain' : 'proved',
        outputComplete: input.resolvedAt !== undefined,
        streams: [],
        stages: [],
        startedAt: null,
        deadlineAt: new Date(clock + 60_000).toISOString(),
        expiresAt: null,
        heartbeatAt: new Date(clock).toISOString(),
        resolved: {
          program: null,
          cwd: tmpdir(),
          envBaselineId: 'test',
          engine: null,
          profile: null,
          interactive: null,
          backend: 'node-reference',
          cleanupScope: 'job',
        },
        retainedRange: null,
        artifacts: [],
        nativeError: null,
      },
    },
    reservations: {},
    version: input.version,
    phase: input.phase,
    requestIdTimestamp: clock,
    admittedAt: clock,
    lifecycleResolvedAt: input.resolvedAt ?? null,
    reservationsReleased: input.resolvedAt !== undefined,
  };
}

function preparedCapture(input: {
  requestId: string;
  operationId: string;
  streamNumber: number;
  output?: OutputSpec;
  name?: 'stdout' | 'stderr';
}): { preparation: CapturePreparation; stream: StreamRef } {
  const name = input.name ?? 'stdout';
  const origin: ArtifactOrigin = {
    requestId: canonicalRequestId(input.requestId),
    owner,
    workerIncarnation: null,
    streamNumber: input.streamNumber,
    direction: 'out',
    kind: 'operation',
    operationId: input.operationId,
    name,
  };
  const stream: StreamRef = {
    owner,
    workerIncarnation: null,
    operationId: input.operationId,
    endpointId: null,
    streamNumber: input.streamNumber,
    kind: name === 'stderr' ? 'process-stderr' : 'process-stdout',
    direction: 'out',
    media: 'bytes',
    halfClose: 'unsupported',
    finalOffset: null,
  };
  return {
    preparation: {
      origin,
      stream,
      output: input.output ?? {},
      producerBufferedBytes: 65_536,
      maxBatchBytes: 65_536,
    },
    stream,
  };
}

interface Opened {
  reservation: OutputReservation;
  capture: OutputCapture;
  stream: StreamRef;
}

async function openStream(
  store: OutputStore,
  input: {
    requestId: string;
    operationId: string;
    streamNumber: number;
    output?: OutputSpec;
    name?: 'stdout' | 'stderr';
  },
): Promise<Opened> {
  const { preparation, stream } = preparedCapture(input);
  const prepared = store.prepare([preparation]);
  expect(prepared.ok).toBe(true);
  if (!prepared.ok) {
    throw new Error('prepare failed');
  }
  const reservation = prepared.value;
  const settled = reservation.settleAdmission({
    kind: 'committed',
    record: admissionRecord({
      requestId: input.requestId,
      operationId: input.operationId,
      phase: 'admitted',
      version: 1,
    }),
    startToken: 'token',
  } satisfies AdmissionDecision);
  expect(settled.ok).toBe(true);
  const dispatch: TransitionDecision = {
    kind: 'committed',
    record: admissionRecord({
      requestId: input.requestId,
      operationId: input.operationId,
      phase: 'started',
      version: 2,
    }),
  };
  if (dispatch.kind !== 'committed') {
    throw new Error('unreachable');
  }
  const opened = await reservation.openSinks(
    dispatch,
    new AbortController().signal,
  );
  expect(opened.ok).toBe(true);
  return {
    reservation,
    capture: reservation.captures[0] as OutputCapture,
    stream,
  };
}

async function append(
  capture: OutputCapture,
  offset: number,
  text: string,
): Promise<import('../output-contract.js').AppendOutcome> {
  const observation = capture.observeBatch();
  const attempt = capture.tryAppend({
    offset,
    bytes: new Uint8Array(Buffer.from(text, 'utf8')),
    observation,
  });
  expect(attempt.kind).toBe('accepted');
  if (attempt.kind !== 'accepted') {
    throw new Error('append was not accepted');
  }
  return attempt.completion;
}

function digestOf(text: string): string {
  return createHash('sha-256').update(Buffer.from(text, 'utf8')).digest('hex');
}

describe('I45 output effect diagnostics', () => {
  function observer() {
    const errors: DiagnosticErrorFact[] = [];
    const timings: number[] = [];
    return {
      errors,
      timings,
      diagnostics: {
        error(fact: DiagnosticErrorFact) {
          errors.push(fact);
          throw new Error('observer');
        },
        timing(_stage: 'rendering', duration: number) {
          timings.push(duration);
          throw new Error('observer');
        },
      },
    };
  }

  async function fixture(id: string, timing = false) {
    const directory = await temporaryDirectory();
    const observed = observer();
    const store = await openStore({
      ...context(directory, limitsWith()),
      diagnostics: observed.diagnostics,
    });
    const opened = await openStream(store, {
      requestId: id,
      operationId: id,
      streamNumber: 951,
      output: {
        capture: 'artifact',
        lineTimestamps: timing ? 'observed' : 'off',
      },
    });
    await append(opened.capture, 0, 'payload-sentinel\n');
    return { directory, store, opened, ...observed };
  }

  async function finish(opened: Opened) {
    opened.capture.endProducer({ kind: 'eof', finalOffset: 17 });
    expect(await opened.capture.finalizeSinks()).toMatchObject({ ok: true });
    return opened.capture.snapshot().status.artifact!;
  }

  it('never publishes a receipt while the timing sidecar handle is still open', async () => {
    const { store, opened } = await fixture('anchor-gating', true);
    opened.capture.endProducer({ kind: 'eof', finalOffset: 17 });
    const { TimingIndex } = await import('./timing.js');
    const close = TimingIndex.prototype.close;
    let entered!: () => void;
    let resume!: () => void;
    const began = new Promise<void>((resolve) => {
      entered = resolve;
    });
    const gate = new Promise<void>((resolve) => {
      resume = resolve;
    });
    const spy = vi
      .spyOn(TimingIndex.prototype, 'close')
      .mockImplementationOnce(async function (
        this: typeof TimingIndex.prototype,
        options,
      ) {
        entered();
        await gate;
        await close.call(this, options);
      });
    const finalizing = opened.capture.finalizeSinks();
    try {
      await Promise.race([
        began,
        finalizing.then(() => {
          throw new Error('Finalized without closing the timing sidecar.');
        }),
      ]);
      expect(opened.capture.snapshot().status.artifact).toBeNull();
      expect(await store.listArtifacts()).toMatchObject({
        ok: true,
        value: { artifacts: [] },
      });
    } finally {
      resume();
      await finalizing;
      spy.mockRestore();
    }
    expect(await finalizing).toMatchObject({ ok: true });
    const artifact = opened.capture.snapshot().status.artifact;
    expect(artifact).not.toBeNull();
    expect(await store.listArtifacts()).toMatchObject({
      ok: true,
      value: { artifacts: [artifact] },
    });
  });

  it('reports a timing sidecar close failure without publishing a receipt', async () => {
    const { store, opened } = await fixture('anchor-close-failure', true);
    opened.capture.endProducer({ kind: 'eof', finalOffset: 17 });
    const { TimingIndex } = await import('./timing.js');
    const spy = vi
      .spyOn(TimingIndex.prototype, 'close')
      .mockRejectedValueOnce(
        new Error('injected timing sidecar close failure'),
      );
    try {
      expect(await opened.capture.finalizeSinks()).toMatchObject({
        ok: false,
        error: {
          phase: 'close',
          message: 'injected timing sidecar close failure',
        },
      });
      expect(opened.capture.snapshot().status.artifact).toBeNull();
      expect(await store.listArtifacts()).toMatchObject({
        ok: true,
        value: { artifacts: [] },
      });
      expect(await opened.reservation.closeSinks()).toMatchObject({
        ok: true,
        value: { complete: true },
      });
    } finally {
      spy.mockRestore();
    }
  });

  it('records fresh capture and receipt read failures without cached refusal events or payloads', async () => {
    const { directory, store, opened, errors, timings } =
      await fixture('diagnostic-read');
    const receipt = await finish(opened);
    expect(
      await opened.capture.read({ cursor: 0, maxBytes: 100, decoder: 'utf-8' }),
    ).toMatchObject({ ok: true });
    expect(timings.length).toBeGreaterThan(0);
    const internal = opened.capture as unknown as {
      files: { data: string };
      context: { root: { directory: string } };
    };
    await rm(join(internal.context.root.directory, internal.files.data));
    expect(
      await opened.capture.read({ cursor: 0, maxBytes: 100, decoder: 'utf-8' }),
    ).toMatchObject({ ok: false });
    expect(errors).toHaveLength(1);
    await store.readArtifact({
      receipt: receipt.receiptId,
      cursor: 0,
      maxBytes: 100,
      decoder: 'utf-8',
    });
    expect(errors).toHaveLength(2);
    expect(errors[0]).toMatchObject({
      code: 'FILE_NOT_FOUND',
      phase: 'read',
      nativeCode: 'ENOENT',
      owner: { sessionId: 'session', generation: 1 },
      operationId: 'diagnostic-read',
    });
    expect(errors[0]!.requestId).toBe(canonicalRequestId('diagnostic-read'));
    expect(Number.isFinite(Date.parse(errors[0]!.at))).toBe(true);
    await store.releaseArtifact(receipt.receiptId);
    await store.readArtifact({
      receipt: receipt.receiptId,
      cursor: 0,
      maxBytes: 100,
      decoder: 'utf-8',
    });
    expect(errors).toHaveLength(2);
    expect(JSON.stringify(errors)).not.toContain(directory);
    expect(JSON.stringify(errors)).not.toContain('payload-sentinel');
  });

  it('observes export and one shared failed deletion task while retaining quota', async () => {
    const { store, opened, errors } = await fixture('diagnostic-delete');
    const receipt = await finish(opened);
    const destination = join(await temporaryDirectory(), 'missing', 'export');
    expect(
      await store.exportArtifact({ receipt: receipt.receiptId, destination }),
    ).toMatchObject({ ok: false });
    expect(errors).toHaveLength(1);
    const internal = opened.capture as unknown as {
      files: { data: string };
      context: { root: { directory: string } };
    };
    const data = join(internal.context.root.directory, internal.files.data);
    await rm(data);
    await mkdir(data);
    await writeFile(join(data, 'occupied'), 'x');
    const quota = (store as DurableOutputStore).diagnostics().quotaUsed;
    const first = store.releaseArtifact(receipt.receiptId);
    const joinedExpiry = store.expireArtifacts();
    expect(await first).toMatchObject({ ok: false });
    expect(await joinedExpiry).toMatchObject({ ok: true, value: 0 });
    expect(errors).toHaveLength(2);
    expect((store as DurableOutputStore).diagnostics().quotaUsed).toBe(quota);
    expect(errors[1]).toMatchObject({
      phase: 'artifact',
      certainty: 'uncertain',
      partialOutput: { retainedBytes: quota },
    });
    await store.releaseArtifact(receipt.receiptId);
    expect(errors).toHaveLength(2);
    await store.expireArtifacts();
    expect(errors).toHaveLength(3);
    await rm(join(data, 'occupied'));
    await rmdir(data);
    await store.expireArtifacts();
    expect((store as DurableOutputStore).diagnostics().quotaUsed).toBe(0);
    expect(errors).toHaveLength(3);
    expect(JSON.stringify(errors)).not.toContain(destination);
  });

  it('observes one failed shared capture release and a later disposal without changing ownership', async () => {
    const { store, opened, errors } = await fixture('diagnostic-cleanup');
    const capture = opened.capture as unknown as {
      storage: {
        handle: import('node:fs/promises').FileHandle | null;
        removeFiles(): Promise<boolean>;
      };
      releaseHandles(): Promise<void>;
      dispose(): Promise<void>;
      isDisposed: boolean;
    };
    const handle = capture.storage.handle!;
    const original = handle.close.bind(handle);
    let fail!: (error: Error) => void;
    const gate = new Promise<void>((_resolve, reject) => {
      fail = reject;
    });
    const spy = vi
      .spyOn(handle, 'close')
      .mockImplementationOnce(() => gate)
      .mockImplementation(original);
    const first = capture.releaseHandles();
    const second = capture.releaseHandles();
    const settled = Promise.allSettled([first, second]);
    fail(new Error('private-path-sentinel'));
    expect(
      (await settled).every((result) => result.status === 'rejected'),
    ).toBe(true);
    expect(errors).toHaveLength(1);
    expect(capture.storage.handle).toBe(handle);
    expect(opened.capture.snapshot().failure).toBeNull();
    await capture.releaseHandles();
    expect(capture.storage.handle).toBeNull();
    expect(errors).toHaveLength(1);
    const remove = capture.storage.removeFiles.bind(capture.storage);
    vi.spyOn(capture.storage, 'removeFiles')
      .mockResolvedValueOnce(false)
      .mockImplementation(remove);
    const quota = (store as DurableOutputStore).diagnostics().quotaUsed;
    await expect(capture.dispose()).rejects.toThrow('deletion remains pending');
    expect(capture.isDisposed).toBe(false);
    expect((store as DurableOutputStore).diagnostics().quotaUsed).toBe(quota);
    expect(errors).toHaveLength(2);
    await capture.dispose();
    expect((store as DurableOutputStore).diagnostics().quotaUsed).toBe(0);
    expect(errors).toHaveLength(2);
    expect(JSON.stringify(errors)).not.toContain('private-path-sentinel');
    spy.mockRestore();
  });

  it('records receipt cleanup retries once and preserves their deletion pin', async () => {
    const { store, opened, errors } = await fixture(
      'diagnostic-receipt-close',
      true,
    );
    const receipt = await finish(opened);
    const { TimingIndex } = await import('./timing.js');
    const original = TimingIndex.prototype.close;
    const spy = vi
      .spyOn(TimingIndex.prototype, 'close')
      .mockRejectedValueOnce(new Error('initial'))
      .mockRejectedValueOnce(new Error('retry'))
      .mockImplementation(original);
    try {
      await expect(store.artifact(receipt.receiptId)).rejects.toThrow(
        'cleanup is pending',
      );
      expect(errors).toHaveLength(1);
      expect(await store.releaseArtifact(receipt.receiptId)).toMatchObject({
        ok: false,
        error: { code: 'ARTIFACT_PIN_CONFLICT' },
      });
      expect(errors).toHaveLength(1);
      expect(await store.close()).toMatchObject({
        ok: true,
        value: { complete: false },
      });
      expect(errors).toHaveLength(2);
      expect(await store.close()).toMatchObject({
        ok: true,
        value: { complete: true },
      });
      expect(errors).toHaveLength(2);
    } finally {
      spy.mockRestore();
    }
  });

  it('records capture read close and export retained-close attempts without counting pin refusals', async () => {
    const { store, opened, errors } = await fixture('diagnostic-read-close');
    const receipt = await finish(opened);
    readCloseFault.enabled = true;
    readCloseFault.remaining = 1;
    await expect(
      opened.capture.read({ cursor: 0, maxBytes: 100, decoder: 'utf-8' }),
    ).rejects.toThrow('capture read close failure');
    expect(errors).toHaveLength(1);
    expect(await store.releaseArtifact(receipt.receiptId)).toMatchObject({
      ok: false,
      error: { code: 'ARTIFACT_PIN_CONFLICT' },
    });
    expect(errors).toHaveLength(1);
    await opened.reservation.closeSinks();
    readCloseFault.remaining = 2;
    const destination = join(await temporaryDirectory(), 'export');
    expect(
      await store.exportArtifact({ receipt: receipt.receiptId, destination }),
    ).toMatchObject({ ok: false });
    expect(await readFile(destination, 'utf8')).toBe('payload-sentinel\n');
    expect(errors).toHaveLength(2);
    expect(await store.close()).toMatchObject({
      ok: true,
      value: { complete: false },
    });
    expect(errors).toHaveLength(3);
    expect(await store.close()).toMatchObject({
      ok: true,
      value: { complete: true },
    });
    expect(errors).toHaveLength(3);
  });

  it('records actual timing-window failures and leaves absent optional timing silent', async () => {
    const { store, opened, errors } = await fixture('diagnostic-window', true);
    const receipt = await finish(opened);
    const { TimingIndex } = await import('./timing.js');
    const spy = vi
      .spyOn(TimingIndex.prototype, 'window')
      .mockRejectedValueOnce(
        Object.assign(new Error('window-secret'), { code: 'EIO' }),
      );
    try {
      await expect(
        store.readArtifact({
          receipt: receipt.receiptId,
          cursor: 0,
          maxBytes: 100,
          decoder: 'utf-8',
          render: 'lines',
        }),
      ).rejects.toThrow('window-secret');
      expect(errors).toHaveLength(1);
      expect(errors[0]).toMatchObject({ phase: 'read', nativeCode: 'EIO' });
    } finally {
      spy.mockRestore();
    }
    const other = await fixture('diagnostic-no-timing');
    const withoutTiming = await finish(other.opened);
    expect(await other.store.artifact(withoutTiming.receiptId)).toMatchObject({
      ok: true,
    });
    expect(other.errors).toEqual([]);
  });

  it('observes swallowed timing sync failure without duplicating normal capture finalization failure', async () => {
    const { opened, errors } = await fixture('diagnostic-timing', true);
    const capture = opened.capture as unknown as {
      timing: { handle: import('node:fs/promises').FileHandle };
      storage: { handle: import('node:fs/promises').FileHandle };
    };
    vi.spyOn(capture.timing.handle, 'sync').mockRejectedValueOnce(
      Object.assign(new Error('timing-secret'), { code: 'EIO' }),
    );
    await finish(opened);
    expect(errors).toHaveLength(1);
    expect(errors[0]).toMatchObject({ phase: 'write', nativeCode: 'EIO' });
    expect(opened.capture.snapshot().failure).toBeNull();
    const second = await fixture('diagnostic-owned-failure');
    const handle = (
      second.opened.capture as unknown as {
        storage: { handle: import('node:fs/promises').FileHandle };
      }
    ).storage.handle;
    vi.spyOn(handle, 'sync').mockRejectedValueOnce(new Error('owned failure'));
    second.opened.capture.endProducer({ kind: 'eof', finalOffset: 17 });
    expect(await second.opened.capture.finalizeSinks()).toMatchObject({
      ok: false,
    });
    expect(second.errors).toEqual([]);
  });

  it('observes failed orphan deletion without inventing an owner or historical recovery event', async () => {
    const directory = await temporaryDirectory();
    const root = join(directory, 'artifacts');
    await mkdir(root);
    const data = join(root, `${'a'.repeat(32)}.bin`);
    await writeFile(data, 'abc');
    const observed = observer();
    const store = await openStore({
      ...context(directory, limitsWith({ artifacts: { retentionMs: 1 } })),
      diagnostics: observed.diagnostics,
    });
    expect(observed.errors).toEqual([]);
    await rm(data);
    await mkdir(data);
    await writeFile(join(data, 'held'), 'x');
    const before = clock;
    clock += 2;
    try {
      await store.expireArtifacts();
      expect(observed.errors).toHaveLength(1);
      expect(observed.errors[0]).toMatchObject({
        code: 'INTERNAL',
        phase: 'artifact',
        partialOutput: { retainedBytes: 3 },
      });
      expect(observed.errors[0]).not.toHaveProperty('owner');
      expect(observed.errors[0]).not.toHaveProperty('requestId');
      expect(observed.errors[0]).not.toHaveProperty('operationId');
      expect((store as DurableOutputStore).diagnostics().quotaUsed).toBe(3);
      await rm(join(data, 'held'));
      await rmdir(data);
      await store.expireArtifacts();
      expect(observed.errors).toHaveLength(1);
      expect((store as DurableOutputStore).diagnostics().quotaUsed).toBe(0);
    } finally {
      clock = before;
    }
  });

  it('I45 catalog observes newly attempted malformed metadata recovery but not unsupported versions', async () => {
    const directory = await temporaryDirectory();
    const root = join(directory, 'artifacts');
    await mkdir(root);
    await writeFile(
      join(root, `${'a'.repeat(32)}.manifest.json`),
      '{private-malformed',
    );
    await writeFile(
      join(root, `${'b'.repeat(32)}.manifest.json`),
      JSON.stringify({ schemaVersion: 99 }),
    );
    const observed = observer();
    const store = await openStore({
      ...context(directory, limitsWith()),
      diagnostics: observed.diagnostics,
    });
    expect(observed.errors).toHaveLength(1);
    expect(observed.errors[0]).toMatchObject({
      code: 'INTERNAL',
      phase: 'artifact',
    });
    expect(observed.errors[0]).not.toHaveProperty('owner');
    store.diagnosticSnapshot!();
    await store.listArtifacts({});
    expect(observed.errors).toHaveLength(1);
    expect(JSON.stringify(observed.errors)).not.toContain('private-malformed');
  });

  it('I45 catalog reports standalone metadata close retries without duplicating producer finalization', async () => {
    const { store, opened, errors } = await fixture('diagnostic-catalog-close');
    metadataCloseFault.enabled = true;
    metadataCloseFault.remaining = 2;
    opened.capture.endProducer({ kind: 'eof', finalOffset: 17 });
    expect(await opened.capture.finalizeSinks()).toMatchObject({ ok: false });
    const receipt = opened.capture.snapshot().status.artifact;
    expect(receipt?.state).toBe('uncertain');
    expect(await store.listArtifacts()).toMatchObject({
      ok: true,
      value: { artifacts: [receipt] },
    });
    expect(errors).toEqual([]);
    expect(await store.close()).toMatchObject({
      ok: true,
      value: { complete: false },
    });
    expect(errors).toHaveLength(1);
    expect(errors[0]).toMatchObject({
      phase: 'cleanup',
      operationId: 'diagnostic-catalog-close',
    });
    await store.close();
    expect(errors).toHaveLength(1);
  });

  it('I45 optional gap sidecars observe malformed supported data and keep missing or future formats silent', async () => {
    const { store, opened, errors } = await fixture('diagnostic-gaps');
    const receipt = await finish(opened);
    const internal = opened.capture as unknown as {
      files: { gaps: string };
      context: { root: { directory: string } };
    };
    const path = join(internal.context.root.directory, internal.files.gaps);
    await rm(path, { force: true });
    await store.artifact(receipt.receiptId);
    expect(errors).toEqual([]);
    await writeFile(path, JSON.stringify({ schemaVersion: 99 }));
    await store.artifact(receipt.receiptId);
    expect(errors).toEqual([]);
    await writeFile(path, '{private-gap');
    await store.artifact(receipt.receiptId);
    expect(errors).toHaveLength(1);
    await writeFile(
      path,
      JSON.stringify({ schemaVersion: 1, ranges: [[3, 1, 0]] }),
    );
    await store.artifact(receipt.receiptId);
    expect(errors).toHaveLength(2);
    expect(errors[0]).toMatchObject({
      code: 'INTERNAL',
      phase: 'read',
      operationId: 'diagnostic-gaps',
    });
    expect(JSON.stringify(errors)).not.toContain('private-gap');
  });

  it('I45 optional timing corrupt-open cleanup retains the exact handle and receipt pin', async () => {
    const { store, opened, errors } = await fixture(
      'diagnostic-corrupt-timing',
      true,
    );
    const receipt = await finish(opened);
    const internal = opened.capture as unknown as {
      files: { timing: string };
      context: { root: { directory: string } };
    };
    await writeFile(
      join(internal.context.root.directory, internal.files.timing),
      Buffer.from([1]),
    );
    const { TimingIndex } = await import('./timing.js');
    const close = TimingIndex.prototype.close;
    const spy = vi
      .spyOn(TimingIndex.prototype, 'close')
      .mockRejectedValueOnce(new Error('startup-close'))
      .mockRejectedValueOnce(new Error('read-close'))
      .mockImplementation(close);
    try {
      await expect(store.artifact(receipt.receiptId)).rejects.toThrow(
        'cleanup is pending',
      );
      expect(errors).toHaveLength(2);
      expect(errors.map((fact) => fact.phase)).toEqual(['read', 'cleanup']);
      expect(await store.releaseArtifact(receipt.receiptId)).toMatchObject({
        ok: false,
        error: { code: 'ARTIFACT_PIN_CONFLICT' },
      });
      await store.close();
      expect(errors).toHaveLength(2);
    } finally {
      spy.mockRestore();
    }
  });

  it('I45 optional inaccessible sidecars preserve errno without copying paths', async () => {
    const { store, opened, errors } = await fixture(
      'diagnostic-inaccessible',
      true,
    );
    const receipt = await finish(opened);
    const files = (
      opened.capture as unknown as { files: { gaps: string; timing: string } }
    ).files;
    optionalReadFault.code = 'EACCES';
    try {
      optionalReadFault.suffix = files.gaps;
      await store.artifact(receipt.receiptId);
      optionalReadFault.suffix = files.timing;
      await store.artifact(receipt.receiptId);
      expect(errors).toHaveLength(2);
      expect(
        errors.every(
          (fact) =>
            fact.code === 'FILE_PERMISSION' && fact.nativeCode === 'EACCES',
        ),
      ).toBe(true);
      expect(JSON.stringify(errors)).not.toContain('private-stat');
      expect(JSON.stringify(errors)).not.toContain(files.gaps);
    } finally {
      optionalReadFault.code = null;
    }
  });

  it('I45 catalog keeps failed enumeration incomplete and observes only the current attempt', async () => {
    const observed = observer();
    optionalReadFault.suffix = 'artifacts';
    optionalReadFault.code = 'EACCES';
    try {
      const store = await openStore({
        ...context(await temporaryDirectory(), limitsWith()),
        diagnostics: observed.diagnostics,
      });
      expect(store.diagnosticSnapshot!().recoveryComplete).toBe(false);
      expect(observed.errors).toHaveLength(1);
      expect(observed.errors[0]).toMatchObject({
        code: 'FILE_PERMISSION',
        nativeCode: 'EACCES',
      });
      store.diagnosticSnapshot!();
      expect(observed.errors).toHaveLength(1);
    } finally {
      optionalReadFault.code = null;
    }
  });

  it('I45 catalog keeps failed size observation incomplete instead of claiming a zero-byte recovery', async () => {
    const directory = await temporaryDirectory();
    const root = join(directory, 'artifacts');
    await mkdir(root);
    const name = `${'d'.repeat(32)}.bin`;
    await writeFile(join(root, name), 'owned');
    const observed = observer();
    optionalReadFault.suffix = name;
    optionalReadFault.code = 'EACCES';
    try {
      const store = await openStore({
        ...context(directory, limitsWith()),
        diagnostics: observed.diagnostics,
      });
      expect(store.diagnosticSnapshot!().recoveryComplete).toBe(false);
      expect(observed.errors).toHaveLength(1);
      expect(observed.errors[0]).toMatchObject({ nativeCode: 'EACCES' });
      const preparation = preparedCapture({
        requestId: 'unrecovered',
        operationId: 'unrecovered',
        streamNumber: 987,
        output: { capture: 'artifact' },
      });
      expect(store.prepare([preparation.preparation])).toMatchObject({
        ok: false,
      });
    } finally {
      optionalReadFault.code = null;
    }
  });

  it('I45 catalog retains incomplete accounting when orphan-only sidecar deletion fails', async () => {
    const directory = await temporaryDirectory();
    const root = join(directory, 'artifacts');
    await mkdir(root);
    const name = `${'e'.repeat(32)}.gaps.json`;
    const path = join(root, name);
    await writeFile(path, 'abc');
    const observed = observer();
    optionalRemoveFault.suffix = name;
    optionalRemoveFault.enabled = true;
    try {
      const store = await openStore({
        ...context(directory, limitsWith()),
        diagnostics: observed.diagnostics,
      });
      expect((await stat(path)).size).toBe(3);
      expect(store.diagnosticSnapshot!().recoveryComplete).toBe(false);
      expect(observed.errors).toHaveLength(1);
      expect(observed.errors[0]).toMatchObject({
        phase: 'artifact',
        nativeCode: 'EACCES',
      });
      expect(
        (store as DurableOutputStore)
          .diagnostics()
          .recoveryWarnings.some((warning) =>
            warning.includes('orphan sidecar removed'),
          ),
      ).toBe(false);
      const preparation = preparedCapture({
        requestId: 'orphan-incomplete',
        operationId: 'orphan-incomplete',
        streamNumber: 988,
        output: { capture: 'artifact' },
      });
      expect(store.prepare([preparation.preparation])).toMatchObject({
        ok: false,
      });
    } finally {
      optionalRemoveFault.enabled = false;
    }
  });

  it('I45 catalog observes retained unknown-origin reader retries once per real close', async () => {
    const directory = await temporaryDirectory();
    const root = join(directory, 'artifacts');
    await mkdir(root);
    await writeFile(
      join(root, `${'c'.repeat(32)}.manifest.json`),
      '{malformed',
    );
    const observed = observer();
    readCloseFault.enabled = true;
    readCloseFault.remaining = 2;
    const store = await openStore({
      ...context(directory, limitsWith()),
      diagnostics: observed.diagnostics,
    });
    expect(observed.errors).toHaveLength(1);
    expect(await store.close()).toMatchObject({
      ok: true,
      value: { complete: false },
    });
    expect(observed.errors).toHaveLength(2);
    expect(observed.errors[1]).toMatchObject({ phase: 'cleanup' });
    expect(observed.errors[1]).not.toHaveProperty('owner');
    expect(await store.close()).toMatchObject({
      ok: true,
      value: { complete: true },
    });
    expect(observed.errors).toHaveLength(2);
  });

  it('I45 catalog delegates one joined metadata cleanup failure to the write caller', async () => {
    const { store, opened, errors } = await fixture('diagnostic-joined-close');
    metadataCloseFault.enabled = true;
    metadataCloseFault.remaining = 1;
    opened.capture.endProducer({ kind: 'eof', finalOffset: 17 });
    expect(await opened.capture.finalizeSinks()).toMatchObject({ ok: false });
    const catalog = (
      store as unknown as {
        catalog: import('../artifacts/catalog.js').ArtifactCatalog;
      }
    ).catalog;
    const pending = (
      catalog as unknown as {
        pendingHandles: Map<string, { close(): Promise<void> }>;
      }
    ).pendingHandles
      .values()
      .next().value!;
    const original = pending.close;
    let began!: () => void;
    let fail!: (error: Error) => void;
    const started = new Promise<void>((resolve) => {
      began = resolve;
    });
    const held = new Promise<void>((_resolve, reject) => {
      fail = reject;
    });
    pending.close = () => {
      began();
      return held;
    };
    const cleanup = catalog.settleIo();
    await started;
    const writing = catalog.persist(catalog.all()[0]!);
    const settledWrite = Promise.allSettled([writing]);
    await new Promise<void>((resolve) => setImmediate(resolve));
    fail(new Error('joined-close'));
    expect((await settledWrite)[0]).toMatchObject({ status: 'rejected' });
    await cleanup;
    expect(errors).toEqual([]);
    pending.close = async () => {
      throw Object.assign(new Error('standalone-close'), { code: 'ENOENT' });
    };
    await catalog.settleIo();
    expect(errors).toHaveLength(1);
    expect(errors[0]).toMatchObject({ phase: 'cleanup', nativeCode: 'ENOENT' });
    pending.close = original;
    await catalog.settleIo();
    expect(errors).toHaveLength(1);
  });
});

describe('operation internal-buffer capacity', () => {
  it.each(['session', 'global'] as const)(
    'shares %s capacity with captured output and rolls back a refused prepare',
    async (scope) => {
      const store = await openStore(
        context(
          await temporaryDirectory(),
          limitsWith({
            bytes: {
              queuedPerSession: scope === 'session' ? 400_000 : 300_000,
              queuedGlobal: scope === 'global' ? 400_000 : 800_000,
            },
          }),
        ),
      );
      const make = (number: number) => {
        const item = preparedCapture({
          requestId: `buffers-${number}`,
          operationId: `buffers-${number}`,
          streamNumber: number,
          output: { capture: 'discard' },
        });
        if (scope === 'global' && number > 1) {
          const otherOwner = { ...owner, sessionId: `other-${number}` };
          item.preparation.origin.owner = otherOwner;
          item.preparation.stream.owner = otherOwner;
        }
        return item.preparation;
      };
      const first = store.prepare([make(1)], {
        internalBuffers: { perBufferBytes: [100_000] },
      });
      expect(first.ok).toBe(true);
      const refused = store.prepare([make(2)], {
        internalBuffers: { perBufferBytes: [100_000] },
      });
      expect(refused).toMatchObject({
        ok: false,
        error: { code: 'CAPACITY_EXCEEDED', scope },
      });
      // The refused call must return its capture credit; this real capture
      // fits alongside the first operation only when rollback was complete.
      const outputOnly = store.prepare([make(2)]);
      expect(outputOnly.ok).toBe(true);
      if (outputOnly.ok)
        expect(outputOnly.value.rollbackUnsubmitted().ok).toBe(true);
      if (first.ok) expect(first.value.rollbackUnsubmitted().ok).toBe(true);
      const afterRollback = store.prepare([make(3)], {
        internalBuffers: { perBufferBytes: [100_000] },
      });
      expect(afterRollback.ok).toBe(true);
      if (afterRollback.ok) afterRollback.value.rollbackUnsubmitted();
    },
  );

  it('retains uncertain buffers until matching durable resolution and releases once', async () => {
    const store = await openStore(
      context(
        await temporaryDirectory(),
        limitsWith({ bytes: { queuedPerSession: 400_000 } }),
      ),
    );
    const make = (number: number) =>
      preparedCapture({
        requestId: `uncertain-buffers-${number}`,
        operationId: `uncertain-buffers-${number}`,
        streamNumber: number,
        output: { capture: 'discard' },
      }).preparation;
    const capacities = [100_000];
    const first = store.prepare([make(1)], {
      internalBuffers: { perBufferBytes: capacities },
    });
    expect(first.ok).toBe(true);
    if (!first.ok) return;
    capacities[0] = 1; // Caller mutation cannot refund the owned charge.
    expect(
      first.value.settleAdmission({
        kind: 'uncertain',
        record: null,
        error: {
          code: 'INTERNAL',
          phase: 'admission',
          message: 'held acknowledgement',
          retryable: true,
          certainty: 'uncertain',
        },
      }).ok,
    ).toBe(false);
    expect(first.value.rollbackUnsubmitted().ok).toBe(false);
    const prepareNext = () =>
      store.prepare([make(2)], {
        internalBuffers: { perBufferBytes: [100_000] },
      });
    expect(prepareNext().ok).toBe(false);
    const resolution = admissionRecord({
      requestId: 'uncertain-buffers-1',
      operationId: 'uncertain-buffers-1',
      phase: 'lost',
      version: 2,
      resolvedAt: clock,
    });
    expect(await first.value.closeSinks()).toMatchObject({
      ok: true,
      value: { complete: true, pending: [] },
    });
    // Closing output handles cannot refund native resident capacity before
    // the owning operation's durable lifecycle resolves.
    expect(prepareNext().ok).toBe(false);
    expect(
      (
        await first.value.releaseAfterResolution({
          ...resolution,
          owner: { ...owner, generation: 2 },
        })
      ).ok,
    ).toBe(false);
    expect(prepareNext().ok).toBe(false);
    expect((await first.value.releaseAfterResolution(resolution)).ok).toBe(
      true,
    );
    const second = prepareNext();
    expect(second.ok).toBe(true);
    expect((await first.value.releaseAfterResolution(resolution)).ok).toBe(
      true,
    );
    const third = store.prepare([make(3)], {
      internalBuffers: { perBufferBytes: [100_000] },
    });
    expect(third).toMatchObject({
      ok: false,
      error: { code: 'CAPACITY_EXCEEDED' },
    });
    if (second.ok) second.value.rollbackUnsubmitted();
  });

  it('refuses every releaseAfterResolution clause and then accepts the valid record', async () => {
    const resolvable = async (label: string) => {
      const store = await openStore(
        context(
          await temporaryDirectory(),
          limitsWith({ bytes: { queuedPerSession: 400_000 } }),
        ),
      );
      const preparation = preparedCapture({
        requestId: label,
        operationId: label,
        streamNumber: 1,
        output: { capture: 'discard' },
      }).preparation;
      const prepared = store.prepare([preparation], {
        internalBuffers: { perBufferBytes: [100_000] },
      });
      if (!prepared.ok) throw new Error('prepare failed');
      const capture = prepared.value;
      const admitted = admissionRecord({
        requestId: label,
        operationId: label,
        phase: 'admitted',
        version: 1,
      });
      expect(
        capture.settleAdmission({
          kind: 'committed',
          record: admitted,
          startToken: 'token',
        }).ok,
      ).toBe(true);
      return {
        store,
        capture,
        resolved: admissionRecord({
          requestId: label,
          operationId: label,
          phase: 'terminal',
          version: 2,
          resolvedAt: clock,
        }),
        prepareNext: () =>
          store.prepare(
            [
              preparedCapture({
                requestId: `${label}-next`,
                operationId: `${label}-next`,
                streamNumber: 2,
                output: { capture: 'discard' },
              }).preparation,
            ],
            { internalBuffers: { perBufferBytes: [100_000] } },
          ),
      };
    };

    const cases: Array<{
      clause: string;
      mutate: (record: AdmissionRecord) => AdmissionRecord;
    }> = [
      {
        clause: 'another request',
        mutate: (record) => ({
          ...record,
          requestId: canonicalRequestId('elsewhere'),
        }),
      },
      {
        clause: 'another owner',
        mutate: (record) => ({ ...record, owner: { ...owner, generation: 2 } }),
      },
      {
        clause: 'an unresolved lifecycle',
        mutate: (record) => ({ ...record, lifecycleResolvedAt: null }),
      },
      {
        clause: 'unreleased reservations',
        mutate: (record) => ({ ...record, reservationsReleased: false }),
      },
      {
        clause: 'another resource',
        mutate: (record) =>
          record.lookup.lookupKind === 'operation'
            ? ({
                ...record,
                lookup: {
                  lookupKind: 'operation',
                  operation: {
                    ...record.lookup.operation,
                    operationId: 'elsewhere',
                  },
                },
              } as AdmissionRecord)
            : record,
      },
      {
        clause: 'a non-terminal phase',
        mutate: (record) => ({ ...record, phase: 'started' }),
      },
      {
        clause: 'another worker incarnation',
        mutate: (record) => ({ ...record, workerIncarnation: 'w2' }),
      },
      {
        clause: 'a different bound kind',
        mutate: (record) =>
          ({ ...record, kind: 'evaluation' }) as AdmissionRecord,
      },
      {
        clause: 'a different bound config version',
        mutate: (record) => ({ ...record, configVersion: 2 }),
      },
      {
        clause: 'a different bound canonical hash',
        mutate: (record) => ({ ...record, canonicalHash: 'elsewhere' }),
      },
      {
        clause: 'a bound version the record does not advance',
        mutate: (record) => ({ ...record, version: 1 }),
      },
    ];

    for (const [index, entry] of cases.entries()) {
      const fixture = await resolvable(`clause-${index}`);
      expect((await fixture.capture.closeSinks()).ok).toBe(true);
      const refused = await fixture.capture.releaseAfterResolution(
        entry.mutate(fixture.resolved),
      );
      expect(refused).toMatchObject({
        ok: false,
        error: { code: 'REQUEST_CONFLICT' },
      });
      // The transient credits are still charged while the clause is unmet.
      expect(fixture.prepareNext().ok).toBe(false);
      expect(
        (await fixture.capture.releaseAfterResolution(fixture.resolved)).ok,
      ).toBe(true);
      expect(fixture.prepareNext().ok).toBe(true);
    }

    // A released reservation has nothing left to settle, so even the valid
    // record is refused.
    const releasedStore = await openStore(
      context(await temporaryDirectory(), limitsWith()),
    );
    const releasedPrepared = releasedStore.prepare([
      preparedCapture({
        requestId: 'clause-released',
        operationId: 'clause-released',
        streamNumber: 1,
        output: { capture: 'discard' },
      }).preparation,
    ]);
    if (!releasedPrepared.ok) throw new Error('prepare failed');
    const released = releasedPrepared.value;
    expect(released.rollbackUnsubmitted().ok).toBe(true);
    expect(
      await released.releaseAfterResolution(
        admissionRecord({
          requestId: 'clause-released',
          operationId: 'clause-released',
          phase: 'terminal',
          version: 2,
          resolvedAt: clock,
        }),
      ),
    ).toMatchObject({ ok: false, error: { code: 'REQUEST_CONFLICT' } });

    // The record is valid but the owned handles are not released yet.
    const held = await resolvable('clause-handles');
    expect(
      await held.capture.releaseAfterResolution(held.resolved),
    ).toMatchObject({ ok: false, error: { code: 'REQUEST_CONFLICT' } });
    expect((await held.capture.closeSinks()).ok).toBe(true);
    expect((await held.capture.releaseAfterResolution(held.resolved)).ok).toBe(
      true,
    );

    // A stalled append is an owned pending operation.
    let open: () => void = () => undefined;
    const gate = new Promise<void>((resolve) => {
      open = resolve;
    });
    const store = await openStore(
      context(await temporaryDirectory(), limitsWith()),
      {
        holdAppend: () => gate,
      },
    );
    const opened = await openStream(store, {
      requestId: 'clause-pending',
      operationId: 'clause-pending',
      streamNumber: 3,
      output: { capture: 'artifact' },
    });
    const attempt = opened.capture.tryAppend({
      offset: 0,
      bytes: new Uint8Array(Buffer.from('x', 'utf8')),
      observation: null,
    });
    expect(attempt.kind).toBe('accepted');
    const pending = admissionRecord({
      requestId: 'clause-pending',
      operationId: 'clause-pending',
      phase: 'terminal',
      version: 2,
      resolvedAt: clock,
    });
    expect(
      await opened.reservation.releaseAfterResolution(pending),
    ).toMatchObject({ ok: false, error: { code: 'REQUEST_CONFLICT' } });
    open();
    if (attempt.kind === 'accepted') await attempt.completion;
    expect((await opened.reservation.closeSinks()).ok).toBe(true);
    expect((await opened.reservation.releaseAfterResolution(pending)).ok).toBe(
      true,
    );
  });
});

describe('output store capture policies', () => {
  it('retains the exact byte-zero prefix and finalizes a complete artifact', async () => {
    const store = await openStore(
      context(await temporaryDirectory(), limitsWith()),
    );
    const opened = await openStream(store, {
      requestId: 'r1',
      operationId: 'op-1',
      streamNumber: 1,
      output: { capture: 'artifact', digest: 'sha-256' },
    });

    const first = await append(opened.capture, 0, 'hello ');
    expect(first.acceptedBytes).toBe(6);
    const second = await append(opened.capture, 6, 'world');
    expect(second.acceptedBytes).toBe(5);
    expect(second.retainedPrefixEnd).toBe(11);

    const ended = opened.capture.endProducer({ kind: 'eof', finalOffset: 11 });
    expect(ended.ok).toBe(true);
    const finalized = await opened.capture.finalizeSinks();
    expect(finalized.ok).toBe(true);
    const snapshot = opened.capture.snapshot();
    expect(snapshot.status.artifact).not.toBeNull();
    expect(snapshot.status.artifact?.state).toBe('complete');
    expect(snapshot.status.artifact?.byteRange.end).toBe(11);
    expect(snapshot.status.artifact?.digest?.hex).toBe(digestOf('hello world'));
    expect(snapshot.status.outputComplete).toBe(true);
    expect(snapshot.status.disposition).toBe('complete');

    const read = await store.read({
      stream: opened.stream,
      cursor: 0,
      maxBytes: 11,
      decoder: 'utf-8',
    });
    expect(read.ok).toBe(true);
    if (read.ok) {
      expect(read.value.data).toBe('hello world');
      expect(read.value.cursor).toBe(11);
      expect(read.value.truncated).toBe(false);
    }
  });

  it('mints no artifact for a zero-output capture', async () => {
    const store = await openStore(
      context(await temporaryDirectory(), limitsWith()),
    );
    const opened = await openStream(store, {
      requestId: 'r2',
      operationId: 'op-2',
      streamNumber: 2,
      output: { capture: 'artifact' },
    });
    opened.capture.endProducer({ kind: 'eof', finalOffset: 0 });
    await opened.capture.finalizeSinks();
    expect(opened.capture.snapshot().status.artifact).toBeNull();
    const listed = await store.listArtifacts();
    expect(listed.ok).toBe(true);
    if (listed.ok) {
      expect(listed.value.artifacts).toHaveLength(0);
    }
  });

  it('reports exact lossy ranges for preview-only output', async () => {
    const store = await openStore(
      context(await temporaryDirectory(), limitsWith()),
    );
    const opened = await openStream(store, {
      requestId: 'r3',
      operationId: 'op-3',
      streamNumber: 3,
      output: { capture: 'preview', previewBytes: 4 },
    });
    const outcome = await append(opened.capture, 0, 'abcdef');
    expect(outcome.acceptedBytes).toBe(6);
    expect(outcome.retainedPrefixEnd).toBe(4);
    expect(outcome.sinks[0]).toEqual({
      sink: 'capture',
      writtenPrefixEnd: 4,
      certainty: 'proved',
    });
    const snapshot = opened.capture.snapshot();
    expect(snapshot.status.disposition).toBe('preview-truncated');
    expect(snapshot.status.gaps?.ranges).toEqual([
      {
        streamNumber: 3,
        direction: 'out',
        start: 4,
        end: 6,
        cause: 'lossy-preview',
      },
    ]);
    expect(snapshot.status.counters.discarded).toBe(2);

    const beyond = await store.read({
      stream: opened.stream,
      cursor: 5,
      maxBytes: 4,
      decoder: 'utf-8',
    });
    expect(beyond.ok).toBe(false);
    if (!beyond.ok) {
      expect(beyond.error.code).toBe('STREAM_CURSOR_OUT_OF_RANGE');
    }
  });

  it('promotes the whole prefix when auto exceeds the preview budget', async () => {
    const store = await openStore(
      context(await temporaryDirectory(), limitsWith()),
    );
    const opened = await openStream(store, {
      requestId: 'r4',
      operationId: 'op-4',
      streamNumber: 4,
      output: { capture: 'auto', previewBytes: 5 },
    });
    await append(opened.capture, 0, 'abcde');
    await append(opened.capture, 5, 'fghij');
    opened.capture.endProducer({ kind: 'eof', finalOffset: 10 });
    const finalized = await opened.capture.finalizeSinks();
    expect(finalized.ok).toBe(true);
    const artifact = opened.capture.snapshot().status.artifact;
    expect(artifact?.state).toBe('complete');
    expect(artifact?.byteRange.end).toBe(10);
    const read = await store.read({
      stream: opened.stream,
      cursor: 0,
      maxBytes: 10,
      decoder: 'utf-8',
    });
    expect(read.ok).toBe(true);
    if (read.ok) {
      expect(read.value.data).toBe('abcdefghij');
    }
  });

  it('holds one prepaid append credit and copies nothing while busy', async () => {
    const store = await openStore(
      context(await temporaryDirectory(), limitsWith()),
    );
    const opened = await openStream(store, {
      requestId: 'r5',
      operationId: 'op-5',
      streamNumber: 5,
      output: { capture: 'artifact' },
    });
    const first = opened.capture.tryAppend({
      offset: 0,
      bytes: new Uint8Array(Buffer.from('abcdefgh', 'utf8')),
      observation: null,
    });
    expect(first.kind).toBe('accepted');
    const busy = opened.capture.tryAppend({
      offset: 8,
      bytes: new Uint8Array(Buffer.from('x', 'utf8')),
      observation: null,
    });
    expect(busy.kind).toBe('busy');
    if (first.kind === 'accepted') {
      await first.completion;
    }
    const after = await append(opened.capture, 8, 'ij');
    expect(after.acceptedBytes).toBe(2);
  });
});

describe('output diagnostic snapshot', () => {
  it('observes the shared shell and orphan quota without rescanning or leaking recovery strings', async () => {
    const directory = await temporaryDirectory();
    const limits = limitsWith();
    const quota = new ArtifactQuota({
      installationBytes: 1_000,
      operationBytes: 1_000,
    });
    const shell = quota.reserve(7, 'shell-owner');
    expect(shell.ok).toBe(true);
    const artifacts = join(directory, 'artifacts');
    await mkdir(artifacts, { recursive: true });
    const orphanName = `${'a'.repeat(32)}.bin`;
    await writeFile(join(artifacts, orphanName), Buffer.alloc(3));
    const store = await DurableOutputStore.open({
      ...context(directory, limits),
      artifactQuota: quota,
    });
    stores.push(store);
    const snapshot = store.diagnosticSnapshot();
    expect(snapshot).toMatchObject({
      artifactCount: 0,
      orphanEvidence: 1,
      quotaUsed: 10,
      quotaLimit: 1_000,
      recoveryComplete: true,
      oldestExpiresAt: null,
    });
    expect(store.diagnostics().recoveryWarnings.length).toBeGreaterThan(0);
    expect(Object.keys(snapshot).sort()).toEqual([
      'artifactCount',
      'captureCount',
      'closed',
      'dimensions',
      'oldestExpiresAt',
      'orphanEvidence',
      'quotaLimit',
      'quotaUsed',
      'recoveryComplete',
    ]);
    expect(JSON.stringify(snapshot)).not.toContain(orphanName);
    expect(JSON.stringify(snapshot)).not.toContain('shell-owner');
    // Diagnostics observe the recovered set, never discover newly written files.
    await writeFile(join(artifacts, `${'b'.repeat(32)}.bin`), Buffer.alloc(11));
    expect(store.diagnosticSnapshot()).toEqual(snapshot);
    expect(quota.used()).toBe(10);
    if (shell.ok) quota.release(shell.reservation);
    expect(store.diagnosticSnapshot().quotaUsed).toBe(3);
    expect(snapshot.quotaUsed).toBe(10);
    // A later failure of a different owner must invalidate aggregate coverage.
    quota.markRecoveryIncomplete('shell recovery fixture');
    expect(store.diagnosticSnapshot().recoveryComplete).toBe(false);
    expect(store.diagnostics().recoveryComplete).toBe(false);
    expect(snapshot.recoveryComplete).toBe(true);
    expect(JSON.stringify(store.diagnosticSnapshot())).not.toContain(
      'shell recovery fixture',
    );
  });

  it('exposes bounded catalog recovery as incomplete without inventing the omitted count', async () => {
    const directory = await temporaryDirectory();
    const artifacts = join(directory, 'artifacts');
    await mkdir(artifacts, { recursive: true });
    for (const id of ['a', 'b', 'c']) {
      await writeFile(join(artifacts, `${id.repeat(32)}.bin`), Buffer.alloc(2));
    }
    const store = await DurableOutputStore.open(
      context(directory, limitsWith({ records: { maxRecords: 2 } })),
    );
    stores.push(store);
    const before = store.diagnosticSnapshot();
    expect(before.recoveryComplete).toBe(false);
    expect(before.artifactCount).toBe(0);
    expect(before.orphanEvidence).toBeLessThan(3);
    expect(before.quotaUsed).toBe(before.orphanEvidence * 2);
    expect(store.diagnosticSnapshot()).toEqual(before);
  });

  it('returns detached actual resident dimensions through reservation rollback and close', async () => {
    const limits = limitsWith();
    const store = await DurableOutputStore.open(
      context(await temporaryDirectory(), limits),
    );
    stores.push(store);
    const original = store.diagnosticSnapshot();
    const prepared = store.prepare(
      [
        preparedCapture({
          requestId: 'diagnostic-resident',
          operationId: 'diagnostic-resident',
          streamNumber: 1,
          output: { capture: 'discard', lineTimestamps: 'observed' },
        }).preparation,
      ],
      { internalBuffers: { perBufferBytes: [1_000, 2_000] } },
    );
    expect(prepared.ok).toBe(true);
    if (!prepared.ok) throw new Error('diagnostic fixture preparation failed');
    const snapshot = store.diagnosticSnapshot();
    const dimension = (name: string) =>
      snapshot.dimensions.find((row) => row.name === name)!;
    expect(snapshot.captureCount).toBe(1);
    expect(dimension('bytes.queuedGlobal').used).toBe(65_536 * 2 + 3_000);
    expect(dimension('gaps.residentBytesGlobal').used).toBe(
      limits.gaps.terminalReservePerStreamDirection,
    );
    expect(dimension('timing.residentBytesGlobal').used).toBeGreaterThan(0);
    expect(snapshot.dimensions.map((row) => row.limit)).toEqual([
      limits.bytes.queuedGlobal,
      limits.gaps.residentBytesGlobal,
      limits.timing.residentBytesGlobal,
      limits.gaps.diskBytesGlobal,
      limits.timing.bytesPerInstallation,
    ]);
    const observed = structuredClone(snapshot);
    Object.assign(snapshot, { captureCount: 999, quotaUsed: 999 });
    Object.assign(snapshot.dimensions[0]!, { used: 999, limit: 1 });
    expect(store.diagnosticSnapshot()).toEqual(observed);
    expect(prepared.value.rollbackUnsubmitted().ok).toBe(true);
    expect(store.diagnosticSnapshot()).toEqual(original);
    expect(observed.captureCount).toBe(1);
    await store.close();
    expect(store.diagnosticSnapshot()).toEqual({ ...original, closed: true });
  });
});

describe('output store reads and recovery', () => {
  it('keeps unknown-origin manifest reader ownership until close is proved', async () => {
    const directory = await temporaryDirectory();
    const artifacts = join(directory, 'artifacts');
    await mkdir(artifacts, { recursive: true });
    await writeFile(
      join(artifacts, `${'b'.repeat(32)}.manifest.json`),
      '{broken',
    );
    readCloseFault.enabled = true;
    readCloseFault.remaining = 2;
    const store = await openStore(context(directory, limitsWith()));
    const pending = await store.close();
    expect(pending).toMatchObject({ ok: true, value: { complete: false } });
    const closed = await store.close();
    expect(closed).toMatchObject({ ok: true, value: { complete: true } });
  });

  it('pages retained artifact bytes with an exact cursor', async () => {
    const store = await openStore(
      context(await temporaryDirectory(), limitsWith()),
    );
    const opened = await openStream(store, {
      requestId: 'r6',
      operationId: 'op-6',
      streamNumber: 6,
      output: { capture: 'artifact' },
    });
    await append(opened.capture, 0, 'abcdefghij');
    opened.capture.endProducer({ kind: 'eof', finalOffset: 10 });
    await opened.capture.finalizeSinks();
    const receipt = opened.capture.snapshot().status.artifact;
    expect(receipt?.receiptId).toBeTruthy();
    if (receipt === null || receipt === undefined) {
      return;
    }

    const page = await store.readArtifact({
      receipt: receipt.receiptId,
      cursor: 0,
      maxBytes: 4,
      decoder: 'utf-8',
    });
    expect(page.ok).toBe(true);
    if (page.ok) {
      expect(page.value.data).toBe('abcd');
      expect(page.value.cursor).toBe(4);
      expect(page.value.truncated).toBe(true);
      expect(page.value.artifact.receiptId).toBe(receipt.receiptId);
    }
    const next = await store.readArtifact({
      receipt: receipt.receiptId,
      cursor: 4,
      maxBytes: 4,
      decoder: 'utf-8',
    });
    expect(next.ok).toBe(true);
    if (next.ok) {
      expect(next.value.data).toBe('efgh');
      expect(next.value.truncated).toBe(true);
    }
  });

  it('recovers a finalized artifact and its quota after restart', async () => {
    const directory = await temporaryDirectory();
    const limits = limitsWith();
    const first = await openStore(context(directory, limits));
    const opened = await openStream(first, {
      requestId: 'r7',
      operationId: 'op-7',
      streamNumber: 7,
      output: { capture: 'artifact', digest: 'sha-256' },
    });
    await append(opened.capture, 0, 'persisted');
    opened.capture.endProducer({ kind: 'eof', finalOffset: 9 });
    await opened.capture.finalizeSinks();
    const receipt = opened.capture.snapshot().status.artifact;
    expect(receipt?.state).toBe('complete');

    const second = await openStore(context(directory, limits));
    const listed = await second.listArtifacts();
    expect(listed.ok).toBe(true);
    if (listed.ok) {
      expect(listed.value.artifacts).toHaveLength(1);
      expect(listed.value.artifacts[0]?.state).toBe('complete');
      expect(listed.value.artifacts[0]?.digest?.hex).toBe(
        digestOf('persisted'),
      );
    }
    expect(
      (second as unknown as DurableOutputStore).diagnostics().quotaUsed,
    ).toBe(9);
    if (receipt !== null && receipt !== undefined) {
      const read = await second.readArtifact({
        receipt: receipt.receiptId,
        cursor: 0,
        maxBytes: 32,
        decoder: 'utf-8',
      });
      expect(read.ok).toBe(true);
      if (read.ok) {
        expect(read.value.data).toBe('persisted');
      }
    }
  });

  it('reconciles recovered data without a manifest as an uncertain artifact', async () => {
    const directory = await temporaryDirectory();
    const limits = limitsWith();
    const first = await openStore(context(directory, limits));
    const opened = await openStream(first, {
      requestId: 'r8',
      operationId: 'op-8',
      streamNumber: 8,
      output: { capture: 'artifact' },
    });
    await append(opened.capture, 0, 'recovered');
    opened.capture.endProducer({ kind: 'eof', finalOffset: 9 });
    await opened.capture.finalizeSinks();
    const receipt = opened.capture.snapshot().status.artifact;
    expect(receipt).not.toBeNull();
    if (receipt === null || receipt === undefined) {
      return;
    }
    await rm(receipt.localPath);

    const second = await openStore(context(directory, limits));
    const listed = await second.listArtifacts();
    expect(listed.ok).toBe(true);
    if (listed.ok) {
      expect(listed.value.artifacts).toHaveLength(1);
      expect(listed.value.artifacts[0]?.state).toBe('uncertain');
      expect(listed.value.artifacts[0]?.retentionDeadline).not.toBeNull();
    }
  });
});

describe('H2 hostile probes', () => {
  it('reports disk full during capture with the exact retained prefix', async () => {
    const directory = await temporaryDirectory();
    const store = await openStore(context(directory, limitsWith()));
    const opened = await openStream(store, {
      requestId: 'h2-disk-full',
      operationId: 'h2-disk-full',
      streamNumber: 63,
      output: { capture: 'artifact' },
    });
    const first = await append(opened.capture, 0, 'abc');
    expect(first.error).toBeNull();
    dataWriteFault.enabled = true;
    dataWriteFault.remaining = 1;
    const failed = await append(opened.capture, 3, 'defgh');
    expect(failed.error?.code).toBe('DISK_FULL');
    // The exact prefix that reached the disk is retained and reported.
    expect(failed.retainedPrefixEnd).toBe(3);
    expect(opened.capture.snapshot().failure?.code).toBe('DISK_FULL');
    const artifactDirectory = join(directory, 'artifacts');
    const partials = (await readdir(artifactDirectory)).filter((name) =>
      name.endsWith('.partial'),
    );
    expect(partials).toHaveLength(1);
    expect(await readFile(join(artifactDirectory, partials[0]!), 'utf8')).toBe(
      'abc',
    );
  });

  it('exports a receipt after a broker restart', async () => {
    const directory = await temporaryDirectory();
    const limits = limitsWith();
    const first = await openStore(context(directory, limits));
    const opened = await openStream(first, {
      requestId: 'h2-restart',
      operationId: 'h2-restart',
      streamNumber: 61,
      output: { capture: 'artifact' },
    });
    await append(opened.capture, 0, 'restart-bytes');
    opened.capture.endProducer({ kind: 'eof', finalOffset: 13 });
    await opened.capture.finalizeSinks();
    const receipt = opened.capture.snapshot().status.artifact;
    if (receipt === null || receipt === undefined)
      throw new Error('no receipt');
    await first.close();

    const second = await openStore(context(directory, limits));
    const destination = join(await temporaryDirectory(), 'exported.txt');
    const exported = await second.exportArtifact({
      receipt: receipt.receiptId,
      destination,
    });
    if (!exported.ok) throw exported.error;
    expect(exported.value.bytes).toBe(13);
    expect(await readFile(destination, 'utf8')).toBe('restart-bytes');
  });

  it('does not serve a receipt copied from another installation', async () => {
    const directory = await temporaryDirectory();
    const limits = limitsWith();
    const first = await openStore(context(directory, limits));
    const opened = await openStream(first, {
      requestId: 'h2-foreign',
      operationId: 'h2-foreign',
      streamNumber: 62,
      output: { capture: 'artifact' },
    });
    await append(opened.capture, 0, 'foreign');
    opened.capture.endProducer({ kind: 'eof', finalOffset: 7 });
    await opened.capture.finalizeSinks();
    const receipt = opened.capture.snapshot().status.artifact;
    if (receipt === null || receipt === undefined)
      throw new Error('no receipt');
    await first.close();

    // A directory copied from another installation must not be opened as if its
    // receipts belonged here (artifacts.md sections 1 and 8).
    const foreign = await openStore({
      ...context(directory, limits),
      installationId: 'other-installation',
      hostId: 'other-host',
    });
    const read = await foreign.readArtifact({
      receipt: receipt.receiptId,
      cursor: 0,
      maxBytes: 8,
      decoder: 'utf-8',
    });
    expect(read).toMatchObject({
      ok: false,
      error: { code: 'ARTIFACT_NOT_FOUND' },
    });
  });
});

describe('output store quota, retention and release', () => {
  it('refuses the loser of two writers racing one installation quota', async () => {
    const store = await openStore(
      context(
        await temporaryDirectory(),
        limitsWith({ artifacts: { perInstallationBytes: 8 } }),
      ),
    );
    const first = await openStream(store, {
      requestId: 'r9',
      operationId: 'op-9',
      streamNumber: 9,
      output: { capture: 'artifact' },
    });
    const accepted = await append(first.capture, 0, '12345678');
    expect(accepted.acceptedBytes).toBe(8);

    const second = await openStream(store, {
      requestId: 'r10',
      operationId: 'op-10',
      streamNumber: 10,
      output: { capture: 'artifact' },
    });
    const refused = await append(second.capture, 0, 'abcdefgh');
    expect(refused.error?.code).toBe('ARTIFACT_QUOTA_EXCEEDED');
    expect(refused.error?.dimension).toBe('artifacts.perInstallationBytes');
    expect(refused.acceptedBytes).toBe(0);
    expect(refused.retainedPrefixEnd).toBe(0);
    expect(second.capture.snapshot().failure?.code).toBe(
      'ARTIFACT_QUOTA_EXCEEDED',
    );
  });

  it('stops one capture at its own operation bound with no phantom bytes', async () => {
    const store = await openStore(
      context(
        await temporaryDirectory(),
        limitsWith({ artifacts: { perOperationBytes: 8 } }),
      ),
    );
    const opened = await openStream(store, {
      requestId: 'r10a',
      operationId: 'op-10a',
      streamNumber: 10,
      output: { capture: 'artifact' },
    });
    const accepted = await append(opened.capture, 0, '123456');
    expect(accepted.acceptedBytes).toBe(6);
    const refused = await append(opened.capture, 6, '789012');
    expect(refused.error?.code).toBe('ARTIFACT_QUOTA_EXCEEDED');
    expect(refused.error?.dimension).toBe('artifacts.perOperationBytes');
    expect(refused.acceptedBytes).toBe(0);
    expect(refused.retainedPrefixEnd).toBe(6);
    const read = await store.read({
      stream: opened.stream,
      cursor: 0,
      maxBytes: 16,
      decoder: 'utf-8',
    });
    expect(read.ok).toBe(true);
    if (read.ok) {
      expect(read.value.data).toBe('123456');
    }
  });

  it('keeps the deadline unset while the owner is live and expires once it resolves', async () => {
    clock = 1_000_000;
    const store = await openStore(
      context(
        await temporaryDirectory(),
        limitsWith({ artifacts: { retentionMs: 500 } }),
      ),
    );
    const opened = await openStream(store, {
      requestId: 'r11',
      operationId: 'op-11',
      streamNumber: 11,
      output: { capture: 'artifact' },
    });
    await append(opened.capture, 0, 'live');
    opened.capture.endProducer({ kind: 'eof', finalOffset: 4 });
    await opened.capture.finalizeSinks();
    const receipt = opened.capture.snapshot().status.artifact;
    expect(receipt?.retentionDeadline).toBeNull();
    expect(receipt?.expiresAt).toBeNull();
    if (receipt === null || receipt === undefined) {
      return;
    }

    const resolvedAt = await opened.capture.owningTerminal(clock);
    expect(resolvedAt.ok).toBe(true);
    const updated = opened.capture.snapshot().status.artifact;
    expect(updated?.retentionDeadline).toBe(clock + 500);

    const early = await store.expireArtifacts();
    expect(early.ok).toBe(true);
    if (early.ok) {
      expect(early.value).toBe(0);
    }

    clock += 600;
    const expired = await store.expireArtifacts();
    expect(expired.ok).toBe(true);
    if (expired.ok) {
      expect(expired.value).toBe(1);
    }
    const read = await store.readArtifact({
      receipt: receipt.receiptId,
      cursor: 0,
      maxBytes: 8,
      decoder: 'utf-8',
    });
    expect(read.ok).toBe(false);
    if (!read.ok) {
      expect(read.error.code).toBe('ARTIFACT_EXPIRED');
    }
  });

  it('refuses a read after the resolved deadline even before the sweep', async () => {
    clock = 3_000_000;
    const store = await openStore(
      context(
        await temporaryDirectory(),
        limitsWith({ artifacts: { retentionMs: 500 } }),
      ),
    );
    const opened = await openStream(store, {
      requestId: 'r-exp',
      operationId: 'op-exp',
      streamNumber: 21,
      output: { capture: 'artifact' },
    });
    await append(opened.capture, 0, 'expired-bytes');
    opened.capture.endProducer({ kind: 'eof', finalOffset: 13 });
    await opened.capture.finalizeSinks();
    const receipt = opened.capture.snapshot().status.artifact;
    if (receipt === null || receipt === undefined)
      throw new Error('no receipt');
    await opened.capture.owningTerminal(clock);
    // The deadline is authoritative: no sweep has run, yet retention elapsed.
    clock += 600;
    const read = await store.readArtifact({
      receipt: receipt.receiptId,
      cursor: 0,
      maxBytes: 8,
      decoder: 'utf-8',
    });
    expect(read.ok).toBe(false);
    if (!read.ok) expect(read.error.code).toBe('ARTIFACT_EXPIRED');
  });

  it('retires a resolved preview capture only after its deadline', async () => {
    clock = 2_000_000;
    const store = await openStore(
      context(
        await temporaryDirectory(),
        limitsWith({ records: { completedRetentionMs: 200 } }),
      ),
    );
    const opened = await openStream(store, {
      requestId: 'r12',
      operationId: 'op-12',
      streamNumber: 12,
      output: { capture: 'preview', previewBytes: 16 },
    });
    await append(opened.capture, 0, 'short');
    opened.capture.endProducer({ kind: 'eof', finalOffset: 5 });
    await opened.capture.finalizeSinks();

    const settled = await opened.reservation.releaseAfterResolution(
      admissionRecord({
        requestId: 'r12',
        operationId: 'op-12',
        phase: 'terminal',
        version: 4,
        resolvedAt: clock,
      }),
    );
    expect(settled.ok).toBe(true);

    const before = await store.read({
      stream: opened.stream,
      cursor: 0,
      maxBytes: 8,
      decoder: 'utf-8',
    });
    expect(before.ok).toBe(true);
    expect((await store.expireCaptures()).ok).toBe(true);

    clock += 300;
    const retired = await store.expireCaptures();
    expect(retired.ok).toBe(true);
    if (retired.ok) {
      expect(retired.value).toBe(1);
    }
    const after = await store.read({
      stream: opened.stream,
      cursor: 0,
      maxBytes: 8,
      decoder: 'utf-8',
    });
    expect(after.ok).toBe(false);
    if (!after.ok) {
      expect(after.error.code).toBe('OUTPUT_NOT_RETAINED');
    }
  });

  it('persists a released tombstone before deleting managed data', async () => {
    const directory = await temporaryDirectory();
    const store = await openStore(context(directory, limitsWith()));
    const sinkPath = join(directory, 'user-sink.txt');
    const opened = await openStream(store, {
      requestId: 'r13',
      operationId: 'op-13',
      streamNumber: 13,
      output: {
        capture: 'artifact',
        tee: [{ sink: 'file', path: sinkPath }],
      },
    });
    await append(opened.capture, 0, 'shared');
    opened.capture.endProducer({ kind: 'eof', finalOffset: 6 });
    await opened.capture.finalizeSinks();
    const receipt = opened.capture.snapshot().status.artifact;
    expect(receipt).not.toBeNull();
    if (receipt === null || receipt === undefined) {
      return;
    }
    expect(await readFile(sinkPath, 'utf8')).toBe('shared');

    const released = await store.releaseArtifact(receipt.receiptId);
    expect(released.ok).toBe(true);
    await expect(stat(receipt.localPath)).rejects.toBeTruthy();

    const gone = await store.readArtifact({
      receipt: receipt.receiptId,
      cursor: 0,
      maxBytes: 8,
      decoder: 'utf-8',
    });
    expect(gone.ok).toBe(false);
    if (!gone.ok) {
      expect(gone.error.code).toBe('ARTIFACT_RELEASED');
    }
    const listed = await store.listArtifacts({ state: 'released' });
    expect(listed.ok).toBe(true);
    if (listed.ok) {
      expect(listed.value.artifacts).toHaveLength(1);
    }
    expect(await readFile(sinkPath, 'utf8')).toBe('shared');
  });

  it('reports a discard capture complete once its required tee drained', async () => {
    const directory = await temporaryDirectory();
    const store = await openStore(context(directory, limitsWith()));
    const sinkPath = join(directory, 'discard-sink.txt');
    const opened = await openStream(store, {
      requestId: 'r-discard-tee',
      operationId: 'op-discard-tee',
      streamNumber: 41,
      output: {
        capture: 'discard',
        tee: [{ sink: 'file', path: sinkPath }],
      },
    });
    await append(opened.capture, 0, 'discarded-bytes');
    opened.capture.endProducer({ kind: 'eof', finalOffset: 15 });
    await opened.capture.finalizeSinks();
    const status = opened.capture.snapshot().status;
    // The required sink is the tee; retention is not part of a discard
    // capture's completion proof, so every accepted byte counts as handled.
    expect(status.disposition).toBe('discarded');
    expect(status.counters.discarded).toBe(15);
    expect(status.outputComplete).toBe(true);
    expect(await readFile(sinkPath, 'utf8')).toBe('discarded-bytes');
  });

  it('exports without overwriting and refuses a managed destination', async () => {
    const directory = await temporaryDirectory();
    const store = await openStore(context(directory, limitsWith()));
    const opened = await openStream(store, {
      requestId: 'r14',
      operationId: 'op-14',
      streamNumber: 14,
      output: { capture: 'artifact', digest: 'sha-256' },
    });
    await append(opened.capture, 0, 'exported');
    opened.capture.endProducer({ kind: 'eof', finalOffset: 8 });
    await opened.capture.finalizeSinks();
    const receipt = opened.capture.snapshot().status.artifact;
    if (receipt === null || receipt === undefined) {
      throw new Error('missing receipt');
    }

    const existing = join(directory, 'existing.txt');
    await writeFile(existing, 'keep', 'utf8');
    const collision = await store.exportArtifact({
      receipt: receipt.receiptId,
      destination: existing,
    });
    expect(collision.ok).toBe(false);
    if (!collision.ok) {
      expect(collision.error.code).toBe('FILE_EXISTS');
    }

    const overwritten = await store.exportArtifact({
      receipt: receipt.receiptId,
      destination: existing,
      overwrite: true,
      digest: 'sha-256',
    });
    expect(overwritten.ok).toBe(true);
    if (overwritten.ok) {
      expect(overwritten.value.bytes).toBe(8);
      expect(overwritten.value.digest?.hex).toBe(digestOf('exported'));
    }
    const managed = await store.exportArtifact({
      receipt: receipt.receiptId,
      destination: receipt.localPath,
      overwrite: true,
    });
    expect(managed.ok).toBe(false);
    if (!managed.ok) {
      expect(managed.error.code).toBe('ARGUMENT_INVALID');
    }
  });
});

describe('output store deletion interlocks', () => {
  it('never truncates the artifact through a hardlink alias', async () => {
    const directory = await temporaryDirectory();
    const store = await openStore(context(directory, limitsWith()));
    const opened = await openStream(store, {
      requestId: 'r20',
      operationId: 'op-20',
      streamNumber: 20,
      output: { capture: 'artifact' },
    });
    await append(opened.capture, 0, 'alias');
    opened.capture.endProducer({ kind: 'eof', finalOffset: 5 });
    await opened.capture.finalizeSinks();
    const receipt = opened.capture.snapshot().status.artifact;
    if (receipt === null || receipt === undefined) {
      throw new Error('missing receipt');
    }
    const alias = join(directory, 'alias.txt');
    let linked = true;
    try {
      await link(receipt.localPath, alias);
    } catch {
      linked = false;
    }
    if (!linked) {
      return;
    }
    const outcome = await store.exportArtifact({
      receipt: receipt.receiptId,
      destination: alias,
      overwrite: true,
    });
    expect(outcome.ok).toBe(false);
    if (!outcome.ok) {
      expect(outcome.error.code).toBe('ARGUMENT_INVALID');
    }
    expect(await readFile(receipt.localPath, 'utf8')).toBe('alias');
    expect(await readFile(alias, 'utf8')).toBe('alias');
  });

  it('returns quota exactly once for repeated and concurrent release', async () => {
    const store = await openStore(
      context(await temporaryDirectory(), limitsWith()),
    );
    const first = await openStream(store, {
      requestId: 'r21',
      operationId: 'op-21',
      streamNumber: 21,
      output: { capture: 'artifact' },
    });
    await append(first.capture, 0, 'aaaa');
    first.capture.endProducer({ kind: 'eof', finalOffset: 4 });
    await first.capture.finalizeSinks();
    const second = await openStream(store, {
      requestId: 'r22',
      operationId: 'op-22',
      streamNumber: 22,
      output: { capture: 'artifact' },
    });
    await append(second.capture, 0, 'bbbbb');
    second.capture.endProducer({ kind: 'eof', finalOffset: 5 });
    await second.capture.finalizeSinks();
    const a = first.capture.snapshot().status.artifact;
    const b = second.capture.snapshot().status.artifact;
    if (a === null || a === undefined || b === null || b === undefined) {
      throw new Error('missing receipts');
    }
    const diagnostics = () =>
      (store as unknown as DurableOutputStore).diagnostics();
    expect(diagnostics().quotaUsed).toBe(9);

    const released = await store.releaseArtifact(a.receiptId);
    expect(released.ok).toBe(true);
    // Only the second artifact's five bytes remain charged.
    expect(diagnostics().quotaUsed).toBe(5);

    const again = await store.releaseArtifact(a.receiptId);
    expect(again.ok).toBe(true);
    if (released.ok && again.ok) {
      expect(again.value.releasedAt).toBe(released.value.releasedAt);
    }
    expect(diagnostics().quotaUsed).toBe(5);

    const [one, two] = await Promise.all([
      store.releaseArtifact(b.receiptId),
      store.releaseArtifact(b.receiptId),
    ]);
    expect(one.ok).toBe(true);
    expect(two.ok).toBe(true);
    expect(diagnostics().quotaUsed).toBe(0);
  });

  it('diagnostic snapshot recharges timing and gap ledgers from recovered sidecars and releases them once', async () => {
    const directory = await temporaryDirectory();
    const limits = limitsWith();
    const first = await openStore(context(directory, limits));
    const opened = await openStream(first, {
      requestId: 'r32',
      operationId: 'op-32',
      streamNumber: 48,
      output: { capture: 'artifact', lineTimestamps: 'observed' },
    });
    await append(opened.capture, 0, 'aa\n');
    opened.capture.endProducer({
      kind: 'forced-close',
      observedOffset: 4,
      cause: 'stream-reset',
    });
    await opened.capture.finalizeSinks();
    const receipt = opened.capture.snapshot().status.artifact;
    if (receipt === null || receipt === undefined) {
      throw new Error('missing receipt');
    }
    const diagnostics = (store: OutputStore) =>
      (store as unknown as DurableOutputStore).diagnostics();
    const before = diagnostics(first);
    expect(before.timingBytes).toBeGreaterThan(0);
    expect(before.gapDiskBytes).toBeGreaterThan(0);
    expect(before.quotaUsed).toBeGreaterThan(3);

    const second = await openStore(context(directory, limits));
    const recovered = diagnostics(second);
    const scalar = second.diagnosticSnapshot!();
    expect(
      scalar.dimensions.find(
        (row) => row.name === 'timing.bytesPerInstallation',
      )?.used,
    ).toBe(before.timingBytes);
    expect(
      scalar.dimensions.find((row) => row.name === 'gaps.diskBytesGlobal')
        ?.used,
    ).toBe(before.gapDiskBytes);
    expect(
      scalar.dimensions.find((row) => row.name === 'bytes.queuedGlobal')?.used,
    ).toBe(0);
    expect(recovered.timingBytes).toBe(before.timingBytes);
    expect(recovered.gapDiskBytes).toBe(before.gapDiskBytes);
    expect(recovered.quotaUsed).toBe(before.quotaUsed);
    expect(recovered.recoveryComplete).toBe(true);

    const released = await second.releaseArtifact(receipt.receiptId);
    expect(released.ok).toBe(true);
    const after = diagnostics(second);
    expect(after.timingBytes).toBe(0);
    expect(after.gapDiskBytes).toBe(0);
    expect(after.quotaUsed).toBe(0);
    expect(
      second.diagnosticSnapshot!().dimensions.every((row) => row.used === 0),
    ).toBe(true);
  });

  it('retries the deletion of a tombstone whose data survived a crash', async () => {
    const directory = await temporaryDirectory();
    const artifactId = 'f'.repeat(32);
    const artifacts = join(directory, 'artifacts');
    await mkdir(artifacts, { recursive: true });
    await writeFile(join(artifacts, `${artifactId}.bin`), Buffer.alloc(5, 1));
    const requestId = `r1.1700000000001.${'b'.repeat(32)}`;
    const manifest = {
      schemaVersion: 1,
      artifactId,
      installationId: 'installation',
      hostId: 'host',
      producer: {
        brokerInstance: 'broker',
        workerIncarnation: null,
        backend: 'node-reference',
        version: 'test',
      },
      origin: {
        requestId,
        owner: {
          hostId: 'host',
          brokerInstance: 'broker',
          sessionId: 'session',
          generation: 1,
        },
        workerIncarnation: null,
        streamNumber: 60,
        direction: 'out',
        kind: 'operation',
        operationId: 'op-60',
        name: 'stdout',
      },
      byteRange: { start: 0, end: 5 },
      state: 'released',
      digest: null,
      mediaType: 'application/octet-stream',
      createdAt: '2026-01-01T00:00:00.000Z',
      operationTerminalAt: 1_000,
      finalizedAt: 1_000,
      reconciledAt: null,
      retentionDeadline: 2_000,
      expiresAt: '1970-01-01T00:00:02.000Z',
      releasedAt: '2026-01-01T00:00:01.000Z',
      cleanup: { scope: null, complete: false },
      data: { file: `${artifactId}.bin`, reservedBytes: 5 },
      partialFile: null,
    };
    await writeFile(
      join(artifacts, `${artifactId}.manifest.json`),
      JSON.stringify(manifest),
    );

    const store = await openStore(context(directory, limitsWith()));
    const diagnostics = () =>
      (store as unknown as DurableOutputStore).diagnostics();
    // The surviving bytes are charged, not treated as free space.
    expect(diagnostics().quotaUsed).toBe(5);

    const expired = await store.expireArtifacts();
    expect(expired.ok).toBe(true);
    if (expired.ok) {
      expect(expired.value).toBe(1);
    }
    expect(diagnostics().quotaUsed).toBe(0);
    await expect(
      stat(join(artifacts, `${artifactId}.bin`)),
    ).rejects.toBeTruthy();
  });

  it('refuses fresh captures when recovery accounting is incomplete', async () => {
    const directory = await temporaryDirectory();
    const seed = await openStore(context(directory, limitsWith()));
    for (const [index, requestId] of ['r25', 'r26', 'r27'].entries()) {
      const opened = await openStream(seed, {
        requestId,
        operationId: `op-25-${index}`,
        streamNumber: 40 + index,
        output: { capture: 'artifact' },
      });
      await append(opened.capture, 0, 'x');
      opened.capture.endProducer({ kind: 'eof', finalOffset: 1 });
      await opened.capture.finalizeSinks();
    }
    const reopened = await openStore(
      context(directory, limitsWith({ records: { maxRecords: 2 } })),
    );
    const diagnostics = (
      reopened as unknown as DurableOutputStore
    ).diagnostics();
    expect(diagnostics.recoveryComplete).toBe(false);
    const prepared = reopened.prepare([
      preparedCapture({
        requestId: 'r28',
        operationId: 'op-28',
        streamNumber: 44,
      }).preparation,
    ]);
    expect(prepared.ok).toBe(false);
    if (!prepared.ok) {
      expect(prepared.error.code).toBe('RESOURCE_LIMIT');
      expect(prepared.error.dimension).toBe('records.maxRecords');
    }
  });

  it('stops timing indexing at the per-operation bound and keeps output', async () => {
    const store = await openStore(
      context(
        await temporaryDirectory(),
        limitsWith({ timing: { bytesPerOperation: 64 } }),
      ),
    );
    const opened = await openStream(store, {
      requestId: 'r29',
      operationId: 'op-29',
      streamNumber: 45,
      output: { capture: 'artifact', lineTimestamps: 'observed' },
    });
    for (let index = 0; index < 6; index += 1) {
      await append(opened.capture, index, 'x');
    }
    opened.capture.endProducer({ kind: 'eof', finalOffset: 6 });
    await opened.capture.finalizeSinks();
    const snapshot = opened.capture.snapshot();
    expect(snapshot.status.lineTiming).toBeTruthy();
    expect(snapshot.status.lineTiming?.coverage).toBe('partial');
    expect(snapshot.status.lineTiming?.reason).toBe('budget-exhausted');
    expect(snapshot.status.artifact?.state).toBe('complete');
    const read = await store.read({
      stream: opened.stream,
      cursor: 0,
      maxBytes: 8,
      decoder: 'utf-8',
    });
    expect(read.ok).toBe(true);
    if (read.ok) {
      expect(read.value.data).toBe('xxxxxx');
    }
  });

  it('keeps a terminal gap in its reserve and persists it beside the artifact', async () => {
    const store = await openStore(
      context(
        await temporaryDirectory(),
        limitsWith({
          gaps: {
            rangesPerStreamDirection: 2,
            terminalReservePerStreamDirection: 24,
          },
        }),
      ),
    );
    const opened = await openStream(store, {
      requestId: 'r30',
      operationId: 'op-30',
      streamNumber: 46,
      output: { capture: 'artifact' },
    });
    await append(opened.capture, 0, 'ab');
    const ended = opened.capture.endProducer({
      kind: 'forced-close',
      observedOffset: 4,
      cause: 'stream-reset',
    });
    expect(ended.ok).toBe(true);
    const finalized = await opened.capture.finalizeSinks();
    expect(finalized.ok).toBe(true);
    const snapshot = opened.capture.snapshot();
    expect(snapshot.status.artifact?.state).toBe('partial');
    const receipt = snapshot.status.artifact;
    if (receipt === null || receipt === undefined) {
      throw new Error('missing receipt');
    }
    const read = await store.readArtifact({
      receipt: receipt.receiptId,
      cursor: 0,
      maxBytes: 8,
      decoder: 'utf-8',
    });
    expect(read.ok).toBe(true);
    if (read.ok) {
      expect(read.value.data).toBe('ab');
      expect(read.value.gaps.ranges).toEqual([
        {
          streamNumber: 46,
          direction: 'out',
          start: 2,
          end: 4,
          cause: 'stream-reset',
        },
      ]);
      expect(read.value.gaps.retainedRanges).toBe(1);
    }
  });

  it('refuses system-codepage reads until a native provider is connected', async () => {
    const store = await openStore(
      context(await temporaryDirectory(), limitsWith()),
    );
    const opened = await openStream(store, {
      requestId: 'r31',
      operationId: 'op-31',
      streamNumber: 47,
      output: { capture: 'artifact' },
    });
    await append(opened.capture, 0, 'text');
    opened.capture.endProducer({ kind: 'eof', finalOffset: 4 });
    await opened.capture.finalizeSinks();
    const receipt = opened.capture.snapshot().status.artifact;
    if (receipt === null || receipt === undefined) {
      throw new Error('missing receipt');
    }
    const read = await store.readArtifact({
      receipt: receipt.receiptId,
      cursor: 0,
      maxBytes: 8,
      decoder: 'system-codepage',
    });
    expect(read.ok).toBe(false);
    if (!read.ok) {
      expect(read.error.code).toBe('CAPABILITY_UNAVAILABLE');
      expect(read.error.certainty).toBe('proved');
    }
  });

  it('does not recharge a released tombstone after restart', async () => {
    const directory = await temporaryDirectory();
    const limits = limitsWith();
    const store = await openStore(context(directory, limits));
    const opened = await openStream(store, {
      requestId: 'r23',
      operationId: 'op-23',
      streamNumber: 23,
      output: { capture: 'artifact' },
    });
    await append(opened.capture, 0, 'gone');
    opened.capture.endProducer({ kind: 'eof', finalOffset: 4 });
    await opened.capture.finalizeSinks();
    const receipt = opened.capture.snapshot().status.artifact;
    if (receipt === null || receipt === undefined) {
      throw new Error('missing receipt');
    }
    expect((await store.releaseArtifact(receipt.receiptId)).ok).toBe(true);

    const reopened = await openStore(context(directory, limits));
    expect(
      (reopened as unknown as DurableOutputStore).diagnostics().quotaUsed,
    ).toBe(0);
    const listed = await reopened.listArtifacts();
    expect(listed.ok).toBe(true);
    if (listed.ok) {
      expect(listed.value.artifacts).toHaveLength(1);
      expect(listed.value.artifacts[0]?.state).toBe('released');
    }
  });
});

describe('output store bounded close', () => {
  it('reports a stalled append and keeps its owned handles', async () => {
    let release: () => void = () => undefined;
    const gate = new Promise<void>((resolve) => {
      release = resolve;
    });
    const store = await openStore(
      context(
        await temporaryDirectory(),
        limitsWith({ cancellation: { cleanupObjectiveMs: 60 } }),
      ),
      { holdAppend: () => gate },
    );
    const opened = await openStream(store, {
      requestId: 'r40',
      operationId: 'op-40',
      streamNumber: 50,
      output: { capture: 'artifact' },
    });
    const attempt = opened.capture.tryAppend({
      offset: 0,
      bytes: new Uint8Array(Buffer.from('x', 'utf8')),
      observation: null,
    });
    expect(attempt.kind).toBe('accepted');

    const started = Date.now();
    const closed = await store.close();
    const elapsed = Date.now() - started;
    expect(closed.ok).toBe(true);
    if (closed.ok) {
      expect(closed.value.complete).toBe(false);
      expect(closed.value.pending).toHaveLength(1);
    }
    expect(elapsed).toBeLessThan(5_000);

    release();
    if (attempt.kind === 'accepted') {
      await attempt.completion;
    }

    // The timed-out close did not close the sink under the stalled append, so
    // the real finalization can still flush and commit.
    opened.capture.endProducer({ kind: 'eof', finalOffset: 1 });
    const finalized = await opened.capture.finalizeSinks();
    expect(finalized.ok).toBe(true);
    const receipt = opened.capture.snapshot().status.artifact;
    expect(receipt?.state).toBe('complete');
    if (receipt !== null && receipt !== undefined) {
      expect(await readFile(receipt.localPath, 'utf8')).toBe('x');
    }

    const second = await store.close();
    expect(second.ok).toBe(true);
    if (second.ok) {
      expect(second.value.complete).toBe(true);
      expect(second.value.pending).toHaveLength(0);
    }
  });

  it('reports a stalled artifact read, keeps its pin and refuses new pins', async () => {
    let release: () => void = () => undefined;
    const gate = new Promise<void>((resolve) => {
      release = resolve;
    });
    const store = await openStore(
      context(
        await temporaryDirectory(),
        limitsWith({ cancellation: { cleanupObjectiveMs: 60 } }),
      ),
      { holdReceiptIo: () => gate },
    );
    const opened = await openStream(store, {
      requestId: 'r41',
      operationId: 'op-41',
      streamNumber: 51,
      output: { capture: 'artifact' },
    });
    await append(opened.capture, 0, 'read');
    opened.capture.endProducer({ kind: 'eof', finalOffset: 4 });
    await opened.capture.finalizeSinks();
    const receipt = opened.capture.snapshot().status.artifact;
    if (receipt === null || receipt === undefined) {
      throw new Error('missing receipt');
    }

    const pendingRead = store.readArtifact({
      receipt: receipt.receiptId,
      cursor: 0,
      maxBytes: 4,
      decoder: 'utf-8',
    });
    await new Promise((resolve) => setTimeout(resolve, 30));

    const closed = await store.close();
    expect(closed.ok).toBe(true);
    if (closed.ok) {
      expect(closed.value.complete).toBe(false);
      expect(closed.value.pending).toHaveLength(1);
    }

    const refusedRelease = await store.releaseArtifact(receipt.receiptId);
    expect(refusedRelease.ok).toBe(false);
    if (!refusedRelease.ok) {
      expect(refusedRelease.error.code).toBe('ARTIFACT_PIN_CONFLICT');
    }
    const refusedRead = await store.readArtifact({
      receipt: receipt.receiptId,
      cursor: 0,
      maxBytes: 4,
      decoder: 'utf-8',
    });
    expect(refusedRead.ok).toBe(false);
    if (!refusedRead.ok) {
      expect(refusedRead.error.code).toBe('ARTIFACT_PIN_CONFLICT');
      expect(refusedRead.error.retryable).toBe(false);
    }

    release();
    const page = await pendingRead;
    expect(page.ok).toBe(true);
    const after = await store.close();
    expect(after.ok).toBe(true);
    if (after.ok) {
      expect(after.value.complete).toBe(true);
    }
  });

  it('never closes sinks under an active finalization', async () => {
    let release: () => void = () => undefined;
    const gate = new Promise<void>((resolve) => {
      release = resolve;
    });
    const store = await openStore(
      context(
        await temporaryDirectory(),
        limitsWith({ cancellation: { cleanupObjectiveMs: 60 } }),
      ),
      { holdFinalize: () => gate },
    );
    const opened = await openStream(store, {
      requestId: 'r42',
      operationId: 'op-42',
      streamNumber: 52,
      output: { capture: 'artifact' },
    });
    await append(opened.capture, 0, 'x');
    opened.capture.endProducer({ kind: 'eof', finalOffset: 1 });
    const finalize = opened.capture.finalizeSinks();
    await new Promise((resolve) => setTimeout(resolve, 30));

    const [first, second] = await Promise.all([store.close(), store.close()]);
    expect(first.ok).toBe(true);
    expect(second.ok).toBe(true);
    if (first.ok) {
      expect(first.value.complete).toBe(false);
      expect(first.value.pending).toHaveLength(1);
    }
    if (second.ok) {
      expect(second.value.complete).toBe(false);
    }

    release();
    const finalized = await finalize;
    expect(finalized.ok).toBe(true);
    const receipt = opened.capture.snapshot().status.artifact;
    expect(receipt?.state).toBe('complete');
    if (receipt !== null && receipt !== undefined) {
      // The sink was flushed and committed after the stall, not closed under it.
      expect(await readFile(receipt.localPath, 'utf8')).toBe('x');
    }
    const third = await store.close();
    expect(third.ok).toBe(true);
    if (third.ok) {
      expect(third.value.complete).toBe(true);
    }
  });

  it('refuses a late finalization after an early close released the sinks', async () => {
    const store = await openStore(
      context(
        await temporaryDirectory(),
        limitsWith({ cancellation: { cleanupObjectiveMs: 60 } }),
      ),
    );
    const opened = await openStream(store, {
      requestId: 'r43',
      operationId: 'op-43',
      streamNumber: 53,
      output: { capture: 'artifact' },
    });
    await append(opened.capture, 0, 'x');
    const closed = await store.close();
    expect(closed.ok).toBe(true);
    if (closed.ok) {
      expect(closed.value.complete).toBe(false);
    }
    const late = await opened.capture.finalizeSinks();
    expect(late.ok).toBe(false);
    if (!late.ok) {
      expect(late.error.code).toBe('OPERATION_TERMINAL');
      expect(late.error.certainty).toBe('uncertain');
    }
    expect(opened.capture.snapshot().status.artifact).toBeNull();
    const second = await store.close();
    expect(second.ok).toBe(true);
    if (second.ok) {
      expect(second.value.complete).toBe(false);
    }
  });

  it('treats an active export as pending and defers expiry', async () => {
    let release: () => void = () => undefined;
    const gate = new Promise<void>((resolve) => {
      release = resolve;
    });
    // holdReceiptIo runs only after the export has acquired its read pin, so
    // this signal proves the pin exists without waiting on wall-clock time.
    let pinned: () => void = () => undefined;
    const pinHeld = new Promise<void>((resolve) => {
      pinned = resolve;
    });
    const base = await temporaryDirectory();
    const store = await openStore(
      context(
        base,
        limitsWith({
          artifacts: { retentionMs: 100 },
          cancellation: { cleanupObjectiveMs: 60 },
        }),
      ),
      {
        holdReceiptIo: () => {
          pinned();
          return gate;
        },
      },
    );
    const opened = await openStream(store, {
      requestId: 'r44',
      operationId: 'op-44',
      streamNumber: 54,
      output: { capture: 'artifact' },
    });
    await append(opened.capture, 0, 'out');
    opened.capture.endProducer({ kind: 'eof', finalOffset: 3 });
    await opened.capture.finalizeSinks();
    await opened.capture.owningTerminal(clock);
    const receipt = opened.capture.snapshot().status.artifact;
    if (receipt === null || receipt === undefined) {
      throw new Error('missing receipt');
    }
    const destination = join(base, 'exported.txt');
    // The export pins the artifact while its deadline is still in the future;
    // expiry after this point must defer to the active reference.
    const pendingExport = store.exportArtifact({
      receipt: receipt.receiptId,
      destination,
    });
    await pinHeld;
    clock += 200;

    const closed = await store.close();
    expect(closed.ok).toBe(true);
    if (closed.ok) {
      expect(closed.value.complete).toBe(false);
      expect(closed.value.pending).toHaveLength(1);
    }
    const expiry = await store.expireArtifacts();
    expect(expiry.ok).toBe(true);
    if (expiry.ok) {
      expect(expiry.value).toBe(0);
    }
    const listed = await store.listArtifacts({ state: 'complete' });
    expect(listed.ok).toBe(true);
    if (listed.ok) {
      expect(listed.value.artifacts).toHaveLength(1);
    }

    release();
    const exported = await pendingExport;
    expect(exported.ok).toBe(true);
    const after = await store.close();
    expect(after.ok).toBe(true);
    if (after.ok) {
      expect(after.value.complete).toBe(true);
    }
  });

  it('does not keep the process alive after a normal close', () => {
    const fixture = fileURLToPath(
      new URL('./close-exit.fixture.mts', import.meta.url),
    );
    const started = Date.now();
    const result = spawnSync(
      process.execPath,
      ['--import', 'tsx/esm', fixture],
      { encoding: 'utf8', timeout: 20_000 },
    );
    const elapsed = Date.now() - started;
    expect(result.status).toBe(0);
    const lines = String(result.stdout ?? '')
      .trim()
      .split('\n')
      .filter(Boolean);
    const last = JSON.parse(lines[lines.length - 1] ?? '{}') as {
      elapsed?: number;
      closed?: { complete?: boolean };
    };
    expect(last.closed?.complete).toBe(true);
    expect(last.elapsed ?? Number.POSITIVE_INFINITY).toBeLessThan(5_000);
    expect(elapsed).toBeLessThan(15_000);
  });
});

describe('output store timing and lifecycle guards', () => {
  it('retains an atomic metadata file handle until its actual close succeeds', async () => {
    const store = await openStore(
      context(await temporaryDirectory(), limitsWith()),
    );
    const opened = await openStream(store, {
      requestId: 'metadata-close',
      operationId: 'metadata-close',
      streamNumber: 914,
      output: { capture: 'artifact' },
    });
    await append(opened.capture, 0, 'owned');
    opened.capture.endProducer({ kind: 'eof', finalOffset: 5 });
    metadataCloseFault.enabled = true;
    metadataCloseFault.remaining = 2;
    expect(await opened.capture.finalizeSinks()).toMatchObject({ ok: false });
    const receipt = opened.capture.snapshot().status.artifact!;
    expect(receipt.state).toBe('uncertain');
    expect(await store.releaseArtifact(receipt.receiptId)).toMatchObject({
      ok: false,
      error: { code: 'ARTIFACT_PIN_CONFLICT' },
    });
    expect(await store.close()).toMatchObject({
      ok: true,
      value: { complete: false },
    });
    expect(await store.close()).toMatchObject({
      ok: true,
      value: { complete: true },
    });
    expect(await store.releaseArtifact(receipt.receiptId)).toMatchObject({
      ok: true,
    });
  });

  it('keeps bytes discoverable and charged when initial manifest publication fails', async () => {
    const root = await temporaryDirectory();
    const store = await openStore(context(root, limitsWith()));
    const opened = await openStream(store, {
      requestId: 'manifest-publication',
      operationId: 'manifest-publication',
      streamNumber: 913,
      output: { capture: 'artifact' },
    });
    await append(opened.capture, 0, 'evidence');
    const capture = opened.capture as unknown as {
      artifactIdentity: string;
      context: { root: { directory: string } };
    };
    const blockedPath = join(
      capture.context.root.directory,
      `${capture.artifactIdentity}.manifest.json`,
    );
    await mkdir(blockedPath);
    opened.capture.endProducer({ kind: 'eof', finalOffset: 8 });
    expect(await opened.capture.finalizeSinks()).toMatchObject({
      ok: false,
      error: { certainty: 'uncertain' },
    });
    const receipt = opened.capture.snapshot().status.artifact!;
    expect(receipt).toMatchObject({
      state: 'uncertain',
      byteRange: { end: 8 },
    });
    expect(
      await store.readArtifact({
        receipt: receipt.receiptId,
        cursor: 0,
        maxBytes: 8,
        decoder: 'utf-8',
      }),
    ).toMatchObject({ ok: true, value: { data: 'evidence' } });
    expect((store as DurableOutputStore).diagnostics().quotaUsed).toBe(8);
    await rmdir(blockedPath);
    expect((await store.releaseArtifact(receipt.receiptId)).ok).toBe(true);
    expect((store as DurableOutputStore).diagnostics().quotaUsed).toBe(0);
  });

  it('retains a live-capture read handle and deletion protection after failed close', async () => {
    const store = await openStore(
      context(await temporaryDirectory(), limitsWith()),
    );
    const opened = await openStream(store, {
      requestId: 'capture-read-close',
      operationId: 'capture-read-close',
      streamNumber: 912,
      output: { capture: 'artifact' },
    });
    await append(opened.capture, 0, 'owned');
    opened.capture.endProducer({ kind: 'eof', finalOffset: 5 });
    await opened.capture.finalizeSinks();
    const receipt = opened.capture.snapshot().status.artifact!;
    readCloseFault.enabled = true;
    readCloseFault.remaining = 2;
    await expect(
      store.read({
        stream: opened.stream,
        cursor: 0,
        maxBytes: 5,
        decoder: 'utf-8',
      }),
    ).rejects.toThrow('capture read close failure');
    expect(await store.releaseArtifact(receipt.receiptId)).toMatchObject({
      ok: false,
      error: { code: 'ARTIFACT_PIN_CONFLICT' },
    });
    expect(await store.close()).toMatchObject({
      ok: true,
      value: { complete: false },
    });
    expect(await store.close()).toMatchObject({
      ok: true,
      value: { complete: true },
    });
    expect(await store.releaseArtifact(receipt.receiptId)).toMatchObject({
      ok: true,
    });
  });

  it('retains a failed artifact-reader close and its deletion pin until reconciliation', async () => {
    const store = await openStore(
      context(await temporaryDirectory(), limitsWith()),
    );
    const opened = await openStream(store, {
      requestId: 'reader-close',
      operationId: 'reader-close',
      streamNumber: 911,
      output: { capture: 'artifact', lineTimestamps: 'observed' },
    });
    await append(opened.capture, 0, 'line\n');
    opened.capture.endProducer({ kind: 'eof', finalOffset: 5 });
    await opened.capture.finalizeSinks();
    const receipt = opened.capture.snapshot().status.artifact!;
    const { TimingIndex } = await import('./timing.js');
    const close = TimingIndex.prototype.close;
    const spy = vi
      .spyOn(TimingIndex.prototype, 'close')
      .mockRejectedValueOnce(new Error('injected read close failure'))
      .mockRejectedValueOnce(new Error('injected retry close failure'))
      .mockImplementation(close);
    try {
      await expect(store.artifact(receipt.receiptId)).rejects.toThrow(
        'cleanup is pending',
      );
      expect(await store.releaseArtifact(receipt.receiptId)).toMatchObject({
        ok: false,
        error: { code: 'ARTIFACT_PIN_CONFLICT' },
      });
      expect(await store.close()).toMatchObject({
        ok: true,
        value: { complete: false },
      });
      expect(await store.close()).toMatchObject({
        ok: true,
        value: { complete: true },
      });
      expect(spy).toHaveBeenCalledTimes(3);
    } finally {
      spy.mockRestore();
    }
  });

  it('pins an artifact preview against concurrent managed deletion', async () => {
    let resume!: () => void;
    let entered!: () => void;
    const gate = new Promise<void>((resolve) => {
      resume = resolve;
    });
    const began = new Promise<void>((resolve) => {
      entered = resolve;
    });
    const store = await openStore(
      context(await temporaryDirectory(), limitsWith()),
      {
        holdReceiptIo: async () => {
          entered();
          await gate;
        },
      },
    );
    const opened = await openStream(store, {
      requestId: 'preview-pin',
      operationId: 'preview-pin',
      streamNumber: 910,
      output: { capture: 'artifact' },
    });
    await append(opened.capture, 0, 'preview');
    opened.capture.endProducer({ kind: 'eof', finalOffset: 7 });
    await opened.capture.finalizeSinks();
    const receipt = opened.capture.snapshot().status.artifact!;
    const preview = store.artifact(receipt.receiptId);
    await began;
    try {
      expect(await store.releaseArtifact(receipt.receiptId)).toMatchObject({
        ok: false,
        error: { code: 'ARTIFACT_PIN_CONFLICT' },
      });
    } finally {
      resume();
    }
    expect((await preview).ok).toBe(true);
    expect((await store.releaseArtifact(receipt.receiptId)).ok).toBe(true);
  });

  it('indexes observed batches and renders bounded line timestamps', async () => {
    const store = await openStore(
      context(await temporaryDirectory(), limitsWith()),
    );
    const opened = await openStream(store, {
      requestId: 'r15',
      operationId: 'op-15',
      streamNumber: 15,
      output: { capture: 'artifact', lineTimestamps: 'observed' },
    });
    await append(opened.capture, 0, 'aa\nbb\n');
    opened.capture.endProducer({ kind: 'eof', finalOffset: 6 });
    await opened.capture.finalizeSinks();
    const snapshot = opened.capture.snapshot();
    expect(snapshot.status.lineTiming).toBeTruthy();
    expect(snapshot.status.lineTiming?.mode).toBe('observed');
    expect(snapshot.status.lineTiming?.coverage).toBe('complete');
    const receipt = snapshot.status.artifact;
    if (receipt === null || receipt === undefined) {
      throw new Error('missing receipt');
    }
    const lines = await store.readArtifact({
      receipt: receipt.receiptId,
      cursor: 0,
      maxBytes: 64,
      decoder: 'utf-8',
      render: 'lines',
    });
    expect(lines.ok).toBe(true);
    if (lines.ok) {
      expect(lines.value.data).toBe('');
      expect(lines.value.render).toBe('lines');
      const rendered = lines.value.renderedText ?? '';
      expect(rendered.replace(/\[\d\d:\d\d:\d\d\.\d\d\d\] /g, '')).toBe(
        'aa\nbb\n',
      );
      expect(rendered.match(/\[\d\d:\d\d:\d\d\.\d\d\d\] /g)).toHaveLength(2);
    }
    const refused = await store.readArtifact({
      receipt: receipt.receiptId,
      cursor: 0,
      maxBytes: 64,
      decoder: 'bytes',
      render: 'lines',
    });
    expect(refused.ok).toBe(false);
    if (!refused.ok) {
      expect(refused.error.code).toBe('CAPABILITY_UNAVAILABLE');
    }
  });

  it('attributes a CRLF split across pages to one completion', async () => {
    const store = await openStore(
      context(await temporaryDirectory(), limitsWith()),
    );
    const opened = await openStream(store, {
      requestId: 'r15a',
      operationId: 'op-15a',
      streamNumber: 30,
      output: { capture: 'artifact', lineTimestamps: 'observed' },
    });
    await append(opened.capture, 0, 'a\r\nb');
    opened.capture.endProducer({ kind: 'eof', finalOffset: 4 });
    await opened.capture.finalizeSinks();
    const receipt = opened.capture.snapshot().status.artifact;
    if (receipt === null || receipt === undefined) {
      throw new Error('missing receipt');
    }

    const pages: string[] = [];
    let cursor = 0;
    for (let guard = 0; guard < 6; guard += 1) {
      const page = await store.readArtifact({
        receipt: receipt.receiptId,
        cursor,
        maxBytes: 2,
        decoder: 'utf-8',
        render: 'lines',
      });
      expect(page.ok).toBe(true);
      if (!page.ok) {
        break;
      }
      pages.push(page.value.renderedText ?? '');
      if (page.value.cursor === cursor) {
        break;
      }
      cursor = page.value.cursor;
      if (!page.value.truncated) {
        break;
      }
    }
    const joined = pages.join('');
    expect(joined.replace(/\[\d\d:\d\d:\d\d\.\d\d\d\] /g, '')).toBe('a\r\nb');
    expect(joined.match(/\[\d\d:\d\d:\d\d\.\d\d\d\] /g)).toHaveLength(1);
    // D13: the page stops before the undecidable CR instead of reading past
    // maxBytes, and the next page owns the whole CRLF and its one suffix.
    expect(pages[0]).toBe('a');
    expect(pages[1]).toMatch(/^\[\d\d:\d\d:\d\d\.\d\d\d\] \r\n$/);
  });

  it('annotates a bare CR at end of input before its terminator', async () => {
    const store = await openStore(
      context(await temporaryDirectory(), limitsWith()),
    );
    const opened = await openStream(store, {
      requestId: 'r15b',
      operationId: 'op-15b',
      streamNumber: 31,
      output: { capture: 'artifact', lineTimestamps: 'observed' },
    });
    await append(opened.capture, 0, 'x\r');
    opened.capture.endProducer({ kind: 'eof', finalOffset: 2 });
    await opened.capture.finalizeSinks();
    const receipt = opened.capture.snapshot().status.artifact;
    if (receipt === null || receipt === undefined) {
      throw new Error('missing receipt');
    }
    const page = await store.readArtifact({
      receipt: receipt.receiptId,
      cursor: 0,
      maxBytes: 16,
      decoder: 'utf-8',
      render: 'lines',
    });
    expect(page.ok).toBe(true);
    if (page.ok) {
      expect(page.value.renderedText).toMatch(
        /^x\[\d\d:\d\d:\d\d\.\d\d\d\] \r$/,
      );
      expect(page.value.cursor).toBe(2);
    }
  });

  it('produces no timing index when the feature is off', async () => {
    const store = await openStore(
      context(await temporaryDirectory(), limitsWith()),
    );
    const opened = await openStream(store, {
      requestId: 'r16',
      operationId: 'op-16',
      streamNumber: 16,
      output: { capture: 'artifact' },
    });
    expect(opened.capture.observeBatch()).toBeNull();
    await append(opened.capture, 0, 'plain\n');
    opened.capture.endProducer({ kind: 'eof', finalOffset: 6 });
    await opened.capture.finalizeSinks();
    const snapshot = opened.capture.snapshot();
    expect(snapshot.status.lineTiming).toBeNull();
    const receipt = snapshot.status.artifact;
    if (receipt === null || receipt === undefined) {
      throw new Error('missing receipt');
    }
    const read = await store.readArtifact({
      receipt: receipt.receiptId,
      cursor: 0,
      maxBytes: 16,
      decoder: 'utf-8',
      render: 'lines',
    });
    expect(read.ok).toBe(true);
    if (read.ok) {
      expect(read.value.renderedText).toBe('plain\n');
      expect(read.value.timingCoverage.state).toBe('unavailable');
      expect(read.value.timingCoverage.reason).toBe('missing-sidecar');
    }
  });

  it('refuses sink opening without a committed dispatch transition', async () => {
    const store = await openStore(
      context(await temporaryDirectory(), limitsWith()),
    );
    const { preparation } = preparedCapture({
      requestId: 'r17',
      operationId: 'op-17',
      streamNumber: 17,
    });
    const prepared = store.prepare([preparation]);
    expect(prepared.ok).toBe(true);
    if (!prepared.ok) {
      return;
    }
    const reservation = prepared.value;
    reservation.settleAdmission({
      kind: 'committed',
      record: admissionRecord({
        requestId: 'r17',
        operationId: 'op-17',
        phase: 'admitted',
        version: 1,
      }),
      startToken: 'token',
    });
    const dispatch: TransitionDecision = {
      kind: 'committed',
      record: admissionRecord({
        requestId: 'r17',
        operationId: 'op-17',
        phase: 'admitted',
        version: 1,
      }),
    };
    if (dispatch.kind !== 'committed') {
      return;
    }
    const opened = await reservation.openSinks(
      dispatch,
      new AbortController().signal,
    );
    expect(opened.ok).toBe(false);
    if (!opened.ok) {
      expect(opened.error.code).toBe('REQUEST_CONFLICT');
    }
  });

  it('releases a retained reservation without opening sinks', async () => {
    const store = await openStore(
      context(await temporaryDirectory(), limitsWith()),
    );
    const { preparation, stream } = preparedCapture({
      requestId: 'r18',
      operationId: 'op-18',
      streamNumber: 18,
    });
    const prepared = store.prepare([preparation]);
    expect(prepared.ok).toBe(true);
    if (!prepared.ok) {
      return;
    }
    const reservation = prepared.value;
    const retained = reservation.settleAdmission({
      kind: 'retained',
      record: admissionRecord({
        requestId: 'r18',
        operationId: 'op-18',
        phase: 'terminal',
        version: 3,
      }),
    });
    expect(retained.ok).toBe(true);
    const dispatch: TransitionDecision = {
      kind: 'committed',
      record: admissionRecord({
        requestId: 'r18',
        operationId: 'op-18',
        phase: 'started',
        version: 4,
      }),
    };
    if (dispatch.kind !== 'committed') {
      return;
    }
    const opened = await reservation.openSinks(
      dispatch,
      new AbortController().signal,
    );
    expect(opened.ok).toBe(false);
    expect(
      (store as unknown as DurableOutputStore).diagnostics().captureCount,
    ).toBe(0);
    const read = await store.read({
      stream,
      cursor: 0,
      maxBytes: 4,
      decoder: 'utf-8',
    });
    expect(read.ok).toBe(false);
  });

  it('retains a failed native file close until owned-handle reconciliation', async () => {
    const store = await openStore(
      context(await temporaryDirectory(), limitsWith()),
    );
    const opened = await openStream(store, {
      requestId: 'close-failure',
      operationId: 'close-failure',
      streamNumber: 901,
      output: { capture: 'artifact' },
    });
    await append(opened.capture, 0, 'owned');
    const internal = opened.capture as unknown as {
      storage: { handle: import('node:fs/promises').FileHandle | null };
    };
    const handle = internal.storage.handle!;
    const close = handle.close.bind(handle);
    const spy = vi
      .spyOn(handle, 'close')
      .mockRejectedValueOnce(new Error('injected close failure'))
      .mockImplementation(close);
    opened.capture.endProducer({ kind: 'eof', finalOffset: 5 });
    expect((await opened.capture.finalizeSinks()).ok).toBe(false);
    expect(internal.storage.handle).toBe(handle);
    expect(opened.capture.snapshot().failure).not.toBeNull();
    const result = await opened.reservation.closeSinks();
    expect(result).toMatchObject({ ok: true, value: { complete: true } });
    expect(spy).toHaveBeenCalledTimes(2);
    expect(internal.storage.handle).toBeNull();
    expect((await opened.reservation.closeSinks()).ok).toBe(true);
  });

  it('keeps unmanifested disk charges until disposal actually removes the owned file', async () => {
    const store = await openStore(
      context(await temporaryDirectory(), limitsWith()),
    );
    const opened = await openStream(store, {
      requestId: 'dispose-failure',
      operationId: 'dispose-failure',
      streamNumber: 907,
      output: { capture: 'artifact' },
    });
    await append(opened.capture, 0, 'owned');
    const internal = opened.capture as unknown as {
      storage: { removeFiles(): Promise<boolean> };
      dispose(): Promise<void>;
      isDisposed: boolean;
    };
    const storage = internal.storage;
    const remove = storage.removeFiles.bind(storage);
    vi.spyOn(storage, 'removeFiles')
      .mockResolvedValueOnce(false)
      .mockImplementation(remove);
    const charged = (store as DurableOutputStore).diagnostics().quotaUsed;
    expect(charged).toBeGreaterThan(0);
    await expect(internal.dispose()).rejects.toThrow(
      'deletion remains pending',
    );
    expect(internal.isDisposed).toBe(false);
    expect((store as DurableOutputStore).diagnostics().quotaUsed).toBe(charged);
    await internal.dispose();
    expect(internal.isDisposed).toBe(true);
    expect((store as DurableOutputStore).diagnostics().quotaUsed).toBe(0);
  });

  it('refuses finalization as soon as asynchronous handle release begins', async () => {
    const store = await openStore(
      context(await temporaryDirectory(), limitsWith()),
    );
    const opened = await openStream(store, {
      requestId: 'close-in-flight',
      operationId: 'close-in-flight',
      streamNumber: 902,
      output: { capture: 'artifact' },
    });
    await append(opened.capture, 0, 'owned');
    const internal = opened.capture as unknown as {
      storage: { handle: import('node:fs/promises').FileHandle };
    };
    let resume!: () => void;
    let entered!: () => void;
    const gate = new Promise<void>((resolve) => {
      resume = resolve;
    });
    const began = new Promise<void>((resolve) => {
      entered = resolve;
    });
    const handle = internal.storage.handle;
    const close = handle.close.bind(handle);
    vi.spyOn(handle, 'close').mockImplementation(async () => {
      entered();
      await gate;
      await close();
    });
    const closing = store.close();
    await began;
    try {
      const late = await opened.capture.finalizeSinks();
      expect(late).toMatchObject({
        ok: false,
        error: { code: 'OPERATION_TERMINAL' },
      });
      expect(opened.capture.snapshot().status.artifact).toBeNull();
    } finally {
      resume();
      await closing;
    }
  });

  it('never rolls committed or uncertain output reservations back as unsubmitted', async () => {
    const store = await openStore(
      context(await temporaryDirectory(), limitsWith()),
    );
    for (const kind of ['committed', 'uncertain'] as const) {
      const requestId = `fenced-${kind}`;
      const { preparation } = preparedCapture({
        requestId,
        operationId: requestId,
        streamNumber: kind === 'committed' ? 903 : 904,
      });
      const result = store.prepare([preparation]);
      if (!result.ok) throw result.error;
      const decision: AdmissionDecision =
        kind === 'committed'
          ? {
              kind,
              record: admissionRecord({
                requestId,
                operationId: requestId,
                phase: 'admitted',
                version: 1,
              }),
              startToken: 'fixture',
            }
          : {
              kind,
              record: null,
              error: {
                code: 'INTERNAL',
                phase: 'admission',
                message: 'uncertain',
                retryable: false,
                certainty: 'uncertain',
              },
            };
      result.value.settleAdmission(decision);
      expect(result.value.rollbackUnsubmitted().ok).toBe(false);
      expect(
        result.value.settleAdmission({
          kind: 'rejected',
          error: {
            code: 'INTERNAL',
            phase: 'admission',
            message: 'late rejection',
            retryable: false,
          },
        }).ok,
      ).toBe(false);
    }
    expect((store as DurableOutputStore).diagnostics().captureCount).toBe(2);
  });

  it('rolls back mixed-identity preparation atomically and returns its credits immediately', async () => {
    const store = await openStore(
      context(await temporaryDirectory(), limitsWith()),
    );
    const a = preparedCapture({
      requestId: 'identity-a',
      operationId: 'identity-a',
      streamNumber: 905,
    });
    const b = preparedCapture({
      requestId: 'identity-b',
      operationId: 'identity-b',
      streamNumber: 906,
    });
    expect(store.prepare([a.preparation, b.preparation]).ok).toBe(false);
    expect((store as DurableOutputStore).diagnostics().captureCount).toBe(0);
    for (let count = 0; count < 100; count += 1) {
      const reservation = store.prepare([a.preparation]);
      if (!reservation.ok) throw reservation.error;
      expect(reservation.value.rollbackUnsubmitted().ok).toBe(true);
      expect((store as DurableOutputStore).diagnostics().captureCount).toBe(0);
    }
  });

  it('reports incomplete close while a capture is still unfinalized', async () => {
    const store = await openStore(
      context(await temporaryDirectory(), limitsWith()),
    );
    const opened = await openStream(store, {
      requestId: 'r19',
      operationId: 'op-19',
      streamNumber: 19,
      output: { capture: 'artifact' },
    });
    await append(opened.capture, 0, 'open');
    const closed = await store.close();
    expect(closed.ok).toBe(true);
    if (closed.ok) {
      expect(closed.value.complete).toBe(false);
      expect(closed.value.pending).toHaveLength(1);
    }
    const repeated = await store.close();
    expect(repeated.ok).toBe(true);
    if (repeated.ok) {
      expect(repeated.value.complete).toBe(false);
      expect(repeated.value.pending).toHaveLength(1);
    }
  });
});

describe('bounded preview budget fitting', () => {
  async function previewCapture(
    store: OutputStore,
    input: {
      requestId: string;
      operationId: string;
      streamNumber: number;
      name?: 'stdout' | 'stderr';
      output?: OutputSpec;
      text: string;
    },
  ) {
    const opened = await openStream(store, {
      requestId: input.requestId,
      operationId: input.operationId,
      streamNumber: input.streamNumber,
      ...(input.name === undefined ? {} : { name: input.name }),
      output: input.output ?? { capture: 'preview', previewBytes: 4_096 },
    });
    await append(opened.capture, 0, input.text);
    return opened;
  }

  const emptyEncoded = Buffer.byteLength(
    JSON.stringify({ streams: [], budget: { bytes: 0, estimatedTokens: 0 } }),
    'utf8',
  );

  it('fits a source prefix instead of silently omitting an over-budget stream', async () => {
    const store = await openStore(
      context(await temporaryDirectory(), limitsWith()),
    );
    const opened = await previewCapture(store, {
      requestId: 'pv1',
      operationId: 'op-pv1',
      streamNumber: 1,
      text: 'a'.repeat(300),
    });
    const result = await store.preview({
      cursors: [{ stream: opened.stream, cursor: 0 }],
      maxBytes: 300,
      maxEstimatedTokens: 1_000,
      maxEncodedBytes: 500,
    });
    expect(result.ok).toBe(true);
    if (!result.ok) return;
    expect(result.value.streams).toHaveLength(1);
    const entry = result.value.streams[0];
    expect(entry.streamNumber).toBe(1);
    expect(entry.cursor).toBeGreaterThan(0);
    expect(entry.cursor).toBeLessThan(300);
    expect(entry.text).toBe('a'.repeat(entry.cursor));
    expect(result.value.budget.bytes).toBe(entry.cursor);
    expect(
      Buffer.byteLength(JSON.stringify(result.value), 'utf8'),
    ).toBeLessThanOrEqual(500);
  });

  it('refuses a budget below the mandatory envelope instead of an empty success', async () => {
    const store = await openStore(
      context(await temporaryDirectory(), limitsWith()),
    );
    const opened = await previewCapture(store, {
      requestId: 'pv2',
      operationId: 'op-pv2',
      streamNumber: 1,
      text: 'x',
    });
    expect(
      await store.preview({
        cursors: [{ stream: opened.stream, cursor: 0 }],
        maxBytes: 100,
        maxEstimatedTokens: 100,
        maxEncodedBytes: emptyEncoded - 1,
      }),
    ).toMatchObject({ ok: false, error: { code: 'RESPONSE_TOO_LARGE' } });
    for (const suppressed of [
      { maxBytes: 0, maxEstimatedTokens: 100 },
      { maxBytes: 100, maxEstimatedTokens: 0 },
    ]) {
      expect(
        await store.preview({
          cursors: [{ stream: opened.stream, cursor: 0 }],
          ...suppressed,
          maxEncodedBytes: 1,
        }),
      ).toMatchObject({ ok: false, error: { code: 'RESPONSE_TOO_LARGE' } });
      expect(
        await store.preview({
          cursors: [{ stream: opened.stream, cursor: 0 }],
          ...suppressed,
          maxEncodedBytes: emptyEncoded,
        }),
      ).toMatchObject({
        ok: true,
        value: { streams: [], budget: { bytes: 0, estimatedTokens: 0 } },
      });
    }
    // A single stage identity is still mandatory, so a budget that only fits
    // the empty wrapper cannot silently yield an empty progress result.
    expect(
      await store.preview({
        cursors: [{ stream: opened.stream, cursor: 0, stageIndex: 0 }],
        maxBytes: 100,
        maxEstimatedTokens: 100,
        maxEncodedBytes: emptyEncoded,
      }),
    ).toMatchObject({ ok: false, error: { code: 'RESPONSE_TOO_LARGE' } });
  });

  it('keeps every stderr identity and stage index inside the joint budget', async () => {
    const store = await openStore(
      context(await temporaryDirectory(), limitsWith()),
    );
    const opened = await Promise.all([
      previewCapture(store, {
        requestId: 'pv3a',
        operationId: 'op-pv3',
        streamNumber: 12,
        name: 'stderr',
        text: 'a'.repeat(20),
      }),
      previewCapture(store, {
        requestId: 'pv3b',
        operationId: 'op-pv3',
        streamNumber: 15,
        name: 'stderr',
        text: 'b'.repeat(20),
      }),
      previewCapture(store, {
        requestId: 'pv3c',
        operationId: 'op-pv3',
        streamNumber: 18,
        name: 'stderr',
        text: 'c'.repeat(20),
      }),
    ]);
    const result = await store.preview({
      cursors: opened.map((item, index) => ({
        stream: item.stream,
        cursor: 0,
        stageIndex: index,
      })),
      maxBytes: 60,
      maxEstimatedTokens: 100,
      maxEncodedBytes: 4_096,
    });
    expect(result.ok).toBe(true);
    if (!result.ok) return;
    expect(result.value.streams.map((entry) => entry.streamNumber)).toEqual([
      12, 15, 18,
    ]);
    expect(result.value.streams.map((entry) => entry.stageIndex)).toEqual([
      0, 1, 2,
    ]);
    expect(result.value.budget.bytes).toBeLessThanOrEqual(60);
    expect(
      Buffer.byteLength(JSON.stringify(result.value), 'utf8'),
    ).toBeLessThanOrEqual(4_096);
  });

  it('shrinks escaped JSON without slicing a rendered string', async () => {
    const store = await openStore(
      context(await temporaryDirectory(), limitsWith()),
    );
    const text = '"\\\n\t\u0001'.repeat(80);
    const opened = await previewCapture(store, {
      requestId: 'pv4',
      operationId: 'op-pv4',
      streamNumber: 1,
      text,
    });
    const result = await store.preview({
      cursors: [{ stream: opened.stream, cursor: 0 }],
      maxBytes: 600,
      maxEstimatedTokens: 600,
      maxEncodedBytes: 560,
    });
    expect(result.ok).toBe(true);
    if (!result.ok) return;
    const entry = result.value.streams[0];
    expect(entry.cursor).toBeGreaterThan(0);
    expect(entry.text.length).toBeGreaterThan(0);
    expect(entry.text).toBe(text.slice(0, entry.text.length));
    expect(
      Buffer.byteLength(JSON.stringify(result.value), 'utf8'),
    ).toBeLessThanOrEqual(560);
  });

  it('fits line rendering with observed timestamps inside the encoded budget', async () => {
    const store = await openStore(
      context(await temporaryDirectory(), limitsWith()),
    );
    const opened = await previewCapture(store, {
      requestId: 'pv5',
      operationId: 'op-pv5',
      streamNumber: 1,
      output: { capture: 'artifact', lineTimestamps: 'observed' },
      text: Array.from({ length: 30 }, (_value, index) => `line ${index}`).join(
        '\n',
      ),
    });
    const result = await store.preview({
      cursors: [{ stream: opened.stream, cursor: 0 }],
      render: 'lines',
      maxBytes: 400,
      maxEstimatedTokens: 400,
      maxEncodedBytes: 560,
    });
    expect(result.ok).toBe(true);
    if (!result.ok) return;
    const entry = result.value.streams[0];
    expect(entry.render).toBe('lines');
    expect(entry.text).toBe('');
    expect(entry.renderedText).not.toBeNull();
    expect(entry.renderedText?.startsWith('line 0')).toBe(true);
    expect(entry.cursor).toBeGreaterThan(0);
    expect(
      Buffer.byteLength(JSON.stringify(result.value), 'utf8'),
    ).toBeLessThanOrEqual(560);
  });

  it('renders lines with disabled timestamps and reports the coverage honestly', async () => {
    const store = await openStore(
      context(await temporaryDirectory(), limitsWith()),
    );
    const opened = await previewCapture(store, {
      requestId: 'pv6',
      operationId: 'op-pv6',
      streamNumber: 1,
      text: 'plain\n',
    });
    const result = await store.preview({
      cursors: [{ stream: opened.stream, cursor: 0 }],
      render: 'lines',
      maxBytes: 100,
      maxEstimatedTokens: 100,
      maxEncodedBytes: 1_024,
    });
    expect(result.ok).toBe(true);
    if (!result.ok) return;
    expect(result.value.streams[0]?.render).toBe('lines');
    expect(result.value.streams[0]?.timingCoverage).toMatchObject({
      state: 'unavailable',
      reason: 'disabled',
    });
  });

  it('keeps the ample-budget preview unchanged', async () => {
    const store = await openStore(
      context(await temporaryDirectory(), limitsWith()),
    );
    const opened = await previewCapture(store, {
      requestId: 'pv7',
      operationId: 'op-pv7',
      streamNumber: 1,
      text: 'hello',
    });
    const result = await store.preview({
      cursors: [{ stream: opened.stream, cursor: 0 }],
      maxBytes: 1_024,
      maxEstimatedTokens: 1_024,
      maxEncodedBytes: 4_096,
    });
    expect(result.ok).toBe(true);
    if (!result.ok) return;
    expect(result.value.streams[0]).toMatchObject({
      text: 'hello',
      cursor: 5,
      encoding: 'utf8',
    });
    expect(result.value.budget).toEqual({ bytes: 5, estimatedTokens: 2 });
  });
});

describe('joint preview fitting and progress', () => {
  async function openPreview(
    store: OutputStore,
    input: {
      requestId: string;
      operationId: string;
      streamNumber: number;
      name?: 'stdout' | 'stderr';
      text: string;
    },
  ) {
    const opened = await openStream(store, {
      requestId: input.requestId,
      operationId: input.operationId,
      streamNumber: input.streamNumber,
      ...(input.name === undefined ? {} : { name: input.name }),
      output: { capture: 'preview', previewBytes: 8_192 },
    });
    if (input.text.length > 0) await append(opened.capture, 0, input.text);
    return opened;
  }

  it('shares a tight encoded budget across three streams instead of failing', async () => {
    const store = await openStore(
      context(await temporaryDirectory(), limitsWith()),
    );
    const opened = await Promise.all([
      openPreview(store, {
        requestId: 'pj1a',
        operationId: 'op-pj1',
        streamNumber: 12,
        name: 'stderr',
        text: 'a'.repeat(400),
      }),
      openPreview(store, {
        requestId: 'pj1b',
        operationId: 'op-pj1',
        streamNumber: 15,
        name: 'stderr',
        text: 'b'.repeat(400),
      }),
      openPreview(store, {
        requestId: 'pj1c',
        operationId: 'op-pj1',
        streamNumber: 18,
        name: 'stderr',
        text: 'c'.repeat(400),
      }),
    ]);
    const result = await store.preview({
      cursors: opened.map((item, index) => ({
        stream: item.stream,
        cursor: 0,
        stageIndex: index,
      })),
      maxBytes: 1_200,
      maxEstimatedTokens: 1_200,
      maxEncodedBytes: 1_400,
    });
    expect(result.ok).toBe(true);
    if (!result.ok) return;
    // Every stream must receive a positive prefix: a usable joint budget is
    // not reported as impossible.
    expect(result.value.streams).toHaveLength(3);
    for (const entry of result.value.streams) {
      expect(entry.cursor).toBeGreaterThan(0);
      expect(entry.text.length).toBe(entry.cursor);
      expect(entry.stageIndex).toBeDefined();
    }
    expect(
      Buffer.byteLength(JSON.stringify(result.value), 'utf8'),
    ).toBeLessThanOrEqual(1_400);
    expect(result.value.budget.bytes).toBeGreaterThan(0);
  });

  it('refuses a budget smaller than one displayable codepoint but above metadata', async () => {
    const store = await openStore(
      context(await temporaryDirectory(), limitsWith()),
    );
    // An empty range yields the exact mandatory skeleton for one stream.
    const empty = await openPreview(store, {
      requestId: 'pj2a',
      operationId: 'op-pj2',
      streamNumber: 12,
      name: 'stderr',
      text: '',
    });
    const baseline = await store.preview({
      cursors: [{ stream: empty.stream, cursor: 0, stageIndex: 0 }],
      maxBytes: 100,
      maxEstimatedTokens: 100,
      maxEncodedBytes: 4_096,
    });
    expect(baseline.ok).toBe(true);
    if (!baseline.ok) return;
    const skeleton = Buffer.byteLength(JSON.stringify(baseline.value), 'utf8');

    const emoji = await openPreview(store, {
      requestId: 'pj2b',
      operationId: 'op-pj2',
      streamNumber: 15,
      name: 'stderr',
      text: '😀'.repeat(8),
    });
    // Metadata fits, the four-byte codepoint does not.
    expect(
      await store.preview({
        cursors: [{ stream: emoji.stream, cursor: 0, stageIndex: 1 }],
        maxBytes: 100,
        maxEstimatedTokens: 100,
        maxEncodedBytes: skeleton + 1,
      }),
    ).toMatchObject({ ok: false, error: { code: 'RESPONSE_TOO_LARGE' } });
    // A budget that can hold one codepoint must make real progress.
    const progress = await store.preview({
      cursors: [{ stream: emoji.stream, cursor: 0, stageIndex: 1 }],
      maxBytes: 100,
      maxEstimatedTokens: 100,
      maxEncodedBytes: skeleton + 8,
    });
    expect(progress.ok).toBe(true);
    if (!progress.ok) return;
    expect(progress.value.streams[0]?.cursor).toBeGreaterThan(0);
    expect(progress.value.streams[0]?.text.startsWith('😀')).toBe(true);
    expect(
      Buffer.byteLength(JSON.stringify(progress.value), 'utf8'),
    ).toBeLessThanOrEqual(skeleton + 8);
  });

  it('treats a zero encoded budget as too small but zero bytes or tokens as suppression', async () => {
    const store = await openStore(
      context(await temporaryDirectory(), limitsWith()),
    );
    const opened = await openPreview(store, {
      requestId: 'pj3',
      operationId: 'op-pj3',
      streamNumber: 1,
      text: 'abc',
    });
    expect(
      await store.preview({
        cursors: [{ stream: opened.stream, cursor: 0 }],
        maxBytes: 100,
        maxEstimatedTokens: 100,
        maxEncodedBytes: 0,
      }),
    ).toMatchObject({ ok: false, error: { code: 'RESPONSE_TOO_LARGE' } });
    expect(
      await store.preview({
        cursors: [{ stream: opened.stream, cursor: 0 }],
        maxBytes: 0,
        maxEstimatedTokens: 100,
        maxEncodedBytes: 4_096,
      }),
    ).toEqual({
      ok: true,
      value: { streams: [], budget: { bytes: 0, estimatedTokens: 0 } },
    });
    expect(
      await store.preview({
        cursors: [{ stream: opened.stream, cursor: 0 }],
        maxBytes: 100,
        maxEstimatedTokens: 0,
        maxEncodedBytes: 4_096,
      }),
    ).toEqual({
      ok: true,
      value: { streams: [], budget: { bytes: 0, estimatedTokens: 0 } },
    });
  });
});

describe('OUTPUT-STORE-FIX confirmed defects D6-D10', () => {
  async function finishedArtifact(
    store: OutputStore,
    id: string,
    text: string,
    output: OutputSpec = { capture: 'artifact' },
  ) {
    const opened = await openStream(store, {
      requestId: id,
      operationId: id,
      streamNumber: 1,
      output,
    });
    await append(opened.capture, 0, text);
    opened.capture.endProducer({
      kind: 'eof',
      finalOffset: Buffer.byteLength(text),
    });
    expect(await opened.capture.finalizeSinks()).toMatchObject({ ok: true });
    const receipt = opened.capture.snapshot().status.artifact;
    if (receipt === null || receipt === undefined) {
      throw new Error('missing receipt');
    }
    return { opened, receipt };
  }

  const diagnosticsOf = (store: OutputStore) =>
    (store as unknown as DurableOutputStore).diagnostics();

  it('D8 release never follows an artifact directory swapped for a junction', async () => {
    const directory = await temporaryDirectory();
    const store = await openStore(context(directory, limitsWith()));
    const { receipt } = await finishedArtifact(store, 'd8-junction', 'data');
    const artifacts = join(directory, 'artifacts');
    const outside = await temporaryDirectory();
    const decoy = join(outside, `${receipt.artifactId}.bin`);
    await writeFile(decoy, 'unrelated-decoy-data');
    const moved = `${artifacts}.moved`;
    await rename(artifacts, moved);
    await symlink(outside, artifacts, 'junction');
    const quota = diagnosticsOf(store).quotaUsed;
    try {
      const released = await store.releaseArtifact(receipt.receiptId);
      expect(released.ok).toBe(false);
      expect(await readFile(decoy, 'utf8')).toBe('unrelated-decoy-data');
      expect(diagnosticsOf(store).quotaUsed).toBe(quota);
    } finally {
      await rm(artifacts);
      await rename(moved, artifacts);
    }
    // Once the real directory is back, the same release succeeds.
    expect((await store.releaseArtifact(receipt.receiptId)).ok).toBe(true);
    expect(diagnosticsOf(store).quotaUsed).toBe(0);
  });

  it('D8 release unlinks a swapped data symlink without touching its target', async () => {
    const directory = await temporaryDirectory();
    const store = await openStore(context(directory, limitsWith()));
    const { receipt } = await finishedArtifact(store, 'd8-symlink', 'data');
    const victim = join(await temporaryDirectory(), 'victim.bin');
    await writeFile(victim, 'unrelated-user-data');
    const data = join(directory, 'artifacts', `${receipt.artifactId}.bin`);
    await rm(data);
    await symlink(victim, data, 'file');
    expect((await store.releaseArtifact(receipt.receiptId)).ok).toBe(true);
    expect(await readFile(victim, 'utf8')).toBe('unrelated-user-data');
    expect(
      (await readdir(join(directory, 'artifacts'))).includes(
        `${receipt.artifactId}.bin`,
      ),
    ).toBe(false);
  });

  it('D7 the production retention sweep reclaims expired artifacts without a caller', async () => {
    const directory = await temporaryDirectory();
    const limits = limitsWith({ artifacts: { retentionMs: 1_000 } });
    const store = await openStore(context(directory, limits), {
      retentionSweepMs: 10,
    });
    const { opened, receipt } = await finishedArtifact(
      store,
      'd7-sweep',
      'payload',
    );
    expect(diagnosticsOf(store).quotaUsed).toBe(7);
    expect((await opened.capture.owningTerminal(clock)).ok).toBe(true);
    const deadline =
      opened.capture.snapshot().status.artifact!.retentionDeadline!;
    expect(deadline).toBe(clock + 1_000);
    // Not yet due: the sweep must leave it alone.
    await new Promise((resolve) => setTimeout(resolve, 50));
    expect(diagnosticsOf(store).quotaUsed).toBe(7);
    clock = deadline + 1;
    const until = Date.now() + 30_000;
    while (diagnosticsOf(store).quotaUsed !== 0 && Date.now() < until) {
      await new Promise((resolve) => setTimeout(resolve, 10));
    }
    expect(diagnosticsOf(store).quotaUsed).toBe(0);
    const remaining = (await readdir(join(directory, 'artifacts'))).filter(
      (name) =>
        name.startsWith(receipt.artifactId) && !name.endsWith('.manifest.json'),
    );
    expect(remaining).toEqual([]);
    const manifest = JSON.parse(
      await readFile(
        join(directory, 'artifacts', `${receipt.artifactId}.manifest.json`),
        'utf8',
      ),
    ) as { state: string };
    expect(manifest.state).toBe('expired');
  });

  it('D9 data spooled before manifest finalization reconciles to a discoverable uncertain record', async () => {
    const directory = await temporaryDirectory();
    const limits = limitsWith();
    const store = await openStore(context(directory, limits));
    const opened = await openStream(store, {
      requestId: 'd9-crash',
      operationId: 'd9-crash',
      streamNumber: 1,
      output: { capture: 'artifact' },
    });
    await append(opened.capture, 0, 'spooled-prefix');
    // A crash now leaves exactly these files: copy them as the crash would.
    const crashed = await temporaryDirectory();
    await cp(directory, crashed, { recursive: true });
    const recovered = await openStore(context(crashed, limits));
    const listed = await recovered.listArtifacts({});
    expect(listed.ok).toBe(true);
    if (!listed.ok) return;
    const entry = listed.value.artifacts.find(
      (candidate) =>
        candidate.origin.kind === 'operation' &&
        candidate.origin.operationId === 'd9-crash',
    );
    expect(entry).toBeDefined();
    expect(entry!.state).toBe('uncertain');
    expect(entry!.origin).toEqual(
      preparedCapture({
        requestId: 'd9-crash',
        operationId: 'd9-crash',
        streamNumber: 1,
      }).preparation.origin,
    );
    expect(entry!.byteRange).toEqual({ start: 0, end: 14 });
    const manifest = JSON.parse(
      await readFile(
        join(crashed, 'artifacts', `${entry!.artifactId}.manifest.json`),
        'utf8',
      ),
    ) as { reconciledAt: number; retentionDeadline: number };
    expect(manifest.reconciledAt).toBe(clock);
    expect(manifest.retentionDeadline).toBe(
      clock + limits.artifacts.retentionMs,
    );
    const read = await recovered.readArtifact({
      receipt: entry!.receiptId,
      cursor: 0,
      maxBytes: 100,
      decoder: 'utf-8',
    });
    expect(read.ok && read.value.data).toBe('spooled-prefix');
  });

  it('D10 a recorded digest that no longer verifies is not complete after restart', async () => {
    const directory = await temporaryDirectory();
    const limits = limitsWith();
    const first = await openStore(context(directory, limits));
    const { receipt } = await finishedArtifact(
      first,
      'd10-digest',
      'digest-protected',
      { capture: 'artifact', digest: 'sha-256' },
    );
    expect(receipt.state).toBe('complete');
    expect(receipt.digest?.hex).toBe(digestOf('digest-protected'));
    const intact = await finishedArtifact(first, 'd10-intact', 'intact', {
      capture: 'artifact',
      digest: 'sha-256',
    });
    const data = join(directory, 'artifacts', `${receipt.artifactId}.bin`);
    const bytes = await readFile(data);
    bytes[3] = bytes[3]! ^ 0xff;
    await writeFile(data, bytes);
    const second = await openStore(context(directory, limits));
    const listed = await second.listArtifacts({});
    expect(listed.ok).toBe(true);
    if (!listed.ok) return;
    const states = Object.fromEntries(
      listed.value.artifacts.map((entry) => [entry.receiptId, entry.state]),
    );
    expect(states[receipt.receiptId]).toBe('uncertain');
    // An intact digest still loads as complete.
    expect(states[intact.receipt.receiptId]).toBe('complete');
  });

  it('D6 a live capture stops before a split UTF-8 sequence at its retained end', async () => {
    const store = await openStore(
      context(await temporaryDirectory(), limitsWith()),
    );
    const opened = await openStream(store, {
      requestId: 'd6-live',
      operationId: 'd6-live',
      streamNumber: 1,
      output: { capture: 'artifact' },
    });
    const attempt = opened.capture.tryAppend({
      offset: 0,
      bytes: new Uint8Array([...Buffer.from('ready\na'), 0xc3]),
      observation: null,
    });
    expect(attempt.kind).toBe('accepted');
    if (attempt.kind === 'accepted') await attempt.completion;
    for (const decoder of ['utf-8', 'utf-8-lossy'] as const) {
      const read = await opened.capture.read({
        cursor: 0,
        maxBytes: 100,
        decoder,
      });
      expect(read.ok && [read.value.data, read.value.cursor]).toEqual([
        'ready\na',
        7,
      ]);
    }
    // The continuation arrives: the character is decoded whole.
    const rest = opened.capture.tryAppend({
      offset: 8,
      bytes: new Uint8Array([0xa9]),
      observation: null,
    });
    expect(rest.kind).toBe('accepted');
    if (rest.kind === 'accepted') await rest.completion;
    const whole = await opened.capture.read({
      cursor: 7,
      maxBytes: 100,
      decoder: 'utf-8',
    });
    expect(whole.ok && [whole.value.data, whole.value.cursor]).toEqual([
      'é',
      9,
    ]);
  });
});
