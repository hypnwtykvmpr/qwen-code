/** SPDX-License-Identifier: Apache-2.0 */
import { createHash } from 'node:crypto';
import { mkdir, open } from 'node:fs/promises';
import type { FileHandle } from 'node:fs/promises';
import { join } from 'node:path';
import type {
  DrainBeginCandidate,
  DrainBounds,
  DrainControlRecord,
  DrainControlStore,
  DrainFailure,
  DrainIdentity,
  DrainRecordBudget,
  DrainRecordExpectation,
  DrainRecovery,
  DrainResult,
  DrainStoreSnapshot,
  DrainStoreWrite,
  DrainTargetProgress,
} from './drain-contract.js';
import type { ErrorCode } from './types.js';
import {
  isIso8601,
  isPlainObject,
  parseRequestIdTimestamp,
} from './validation.js';

// Both banks, including headers/envelope metadata, are funded before admission stops.
export const DRAIN_STORE_OVERHEAD_BYTES = 8192;
export const DRAIN_RECORD_BASE_BYTES = 16384;
export const DRAIN_TARGET_RESERVE_BYTES = 24576;
const HEADER_BYTES = 64;
const MAGIC = Buffer.from('DRCTL001');
const ID_BYTES = 256;
const FORMAT_MAX_STORE_BYTES = 0xffffffff;

export interface DrainStoreOptions {
  readonly directory: string;
  readonly installationId: string;
  readonly bounds: DrainBounds;
  /** Fault seams operate on the real owned handles; no alternate persistence. */
  readonly io?: {
    readonly write?: (
      handle: FileHandle,
      bytes: Buffer,
      offset: number,
    ) => Promise<number>;
    readonly sync?: (handle: FileHandle) => Promise<void>;
    readonly close?: (handle: FileHandle) => Promise<void>;
  };
}

const exact = (value: unknown, minimum = 0): value is number =>
  typeof value === 'number' && Number.isSafeInteger(value) && value >= minimum;
const finite = (value: unknown): value is number =>
  typeof value === 'number' &&
  Number.isFinite(value) &&
  value >= 0 &&
  value <= Number.MAX_SAFE_INTEGER;
const opaque = (value: unknown): value is string =>
  typeof value === 'string' &&
  value.length > 0 &&
  Buffer.byteLength(value) <= ID_BYTES;
const iso = (value: unknown): value is string =>
  opaque(value) && isIso8601(value);
type FieldNames<T extends string> = T extends `${infer First} ${infer Rest}`
  ? First | FieldNames<Rest>
  : T;
const keys = <T extends string>(
  value: unknown,
  names: T,
): value is { [K in FieldNames<T>]: unknown } =>
  isPlainObject(value) &&
  Object.keys(value).sort().join(',') === names.split(' ').sort().join(',');
const oneOf = (value: unknown, values: string): boolean =>
  typeof value === 'string' && values.split(' ').includes(value);
function canonical(value: unknown): string {
  if (Array.isArray(value)) return `[${value.map(canonical).join(',')}]`;
  if (isPlainObject(value))
    return `{${Object.keys(value)
      .sort()
      .map((key) => `${JSON.stringify(key)}:${canonical(value[key])}`)
      .join(',')}}`;
  return JSON.stringify(value);
}
const same = (left: unknown, right: unknown): boolean =>
  canonical(left) === canonical(right);
const copy = <T>(value: T): T => structuredClone(value);

function checkBounds(bounds: DrainBounds): void {
  if (
    !keys(
      bounds,
      'maxRecords maxTargets maxRecordBytes maxStoreBytes resultMaxBytes errorMaxBytes paginationMax requestRetentionMs',
    ) ||
    !exact(bounds.maxRecords) ||
    !exact(bounds.maxTargets) ||
    !exact(bounds.maxRecordBytes, 1) ||
    !exact(bounds.maxStoreBytes, DRAIN_STORE_OVERHEAD_BYTES) ||
    bounds.maxStoreBytes > FORMAT_MAX_STORE_BYTES ||
    !exact(bounds.resultMaxBytes, 1) ||
    !exact(bounds.errorMaxBytes, 1) ||
    !exact(bounds.paginationMax, 1) ||
    !exact(bounds.requestRetentionMs, 1)
  ) {
    throw new RangeError('Invalid drain storage bounds');
  }
}

/** Conservative full-future funding, including escaped duplicate target identities. */
export function drainRecordBudget(
  bounds: DrainBounds,
  targetCapacity = bounds.maxTargets,
): DrainRecordBudget {
  checkBounds(bounds);
  const minimum =
    DRAIN_RECORD_BASE_BYTES +
    targetCapacity * DRAIN_TARGET_RESERVE_BYTES +
    bounds.resultMaxBytes;
  const reservedStoreBytes = 2 * (bounds.maxRecordBytes + 1);
  if (
    !exact(targetCapacity) ||
    targetCapacity > bounds.maxTargets ||
    !exact(minimum) ||
    bounds.maxRecordBytes < minimum ||
    !exact(reservedStoreBytes) ||
    reservedStoreBytes + DRAIN_STORE_OVERHEAD_BYTES > bounds.maxStoreBytes
  ) {
    throw new RangeError('Drain storage cannot fund the bounded future record');
  }
  return {
    targetCapacity,
    recordMaxBytes: bounds.maxRecordBytes,
    resultMaxBytes: bounds.resultMaxBytes,
    reservedStoreBytes,
  };
}

function identity(value: unknown): value is DrainIdentity {
  return (
    keys(value, 'installationId brokerInstance epoch drainId requestId') &&
    opaque(value.installationId) &&
    opaque(value.brokerInstance) &&
    opaque(value.epoch) &&
    opaque(value.drainId) &&
    parseRequestIdTimestamp(value.requestId) !== null
  );
}
function candidate(value: unknown): value is DrainBeginCandidate {
  if (
    !keys(
      value,
      'identity canonicalHash requestIdTimestamp input anchor deadlineAt deadlineContinuousMs',
    ) ||
    !identity(value.identity) ||
    !opaque(value.canonicalHash) ||
    !exact(value.requestIdTimestamp) ||
    !keys(value.input, 'requestId deadlineMs onDeadline') ||
    !keys(value.anchor, 'continuousMs at retryTimestamp') ||
    value.input.requestId !== value.identity.requestId ||
    parseRequestIdTimestamp(value.input.requestId) !==
      value.requestIdTimestamp ||
    !exact(value.input.deadlineMs) ||
    !oneOf(value.input.onDeadline, 'abort cancel') ||
    !finite(value.anchor.continuousMs) ||
    !iso(value.anchor.at) ||
    !exact(value.anchor.retryTimestamp) ||
    !iso(value.deadlineAt) ||
    !finite(value.deadlineContinuousMs)
  )
    return false;
  return (
    value.deadlineContinuousMs ===
      value.anchor.continuousMs + value.input.deadlineMs &&
    Date.parse(value.deadlineAt) ===
      Date.parse(value.anchor.at) + value.input.deadlineMs
  );
}
function target(value: unknown): boolean {
  return (
    keys(
      value,
      'producer kind operationId requestId owner workerIncarnation',
    ) &&
    oneOf(value.producer, 'managed copy') &&
    oneOf(value.kind, 'spawn pipeline shell cmd-file copy') &&
    (value.producer === 'copy') === (value.kind === 'copy') &&
    opaque(value.operationId) &&
    parseRequestIdTimestamp(value.requestId) !== null &&
    keys(value.owner, 'hostId brokerInstance sessionId generation') &&
    opaque(value.owner.hostId) &&
    opaque(value.owner.brokerInstance) &&
    opaque(value.owner.sessionId) &&
    exact(value.owner.generation, 1) &&
    (value.workerIncarnation === null || opaque(value.workerIncarnation))
  );
}
function progress(value: unknown): value is DrainTargetProgress {
  if (
    !keys(value, 'target cancellationRequested observation') ||
    !target(value.target) ||
    typeof value.cancellationRequested !== 'boolean'
  )
    return false;
  const observed = value.observation;
  if (
    !isPlainObject(observed) ||
    !target(observed['target']) ||
    !same(value.target, observed['target'])
  )
    return false;
  if (observed['kind'] === 'unavailable')
    return (
      keys(observed, 'kind target reason') &&
      oneOf(
        observed.reason,
        'owner-missing identity-mismatch proof-unavailable',
      )
    );
  return (
    keys(observed, 'kind target state terminal lifecycleResolved cleanup') &&
    observed.kind === 'observed' &&
    oneOf(observed.state, 'queued starting running draining') &&
    (observed.terminal === null ||
      oneOf(observed.terminal, 'succeeded failed cancelled timed_out lost')) &&
    typeof observed.lifecycleResolved === 'boolean' &&
    keys(observed.cleanup, 'complete certainty scope') &&
    typeof observed.cleanup.complete === 'boolean' &&
    oneOf(observed.cleanup.certainty, 'proved uncertain') &&
    (observed.cleanup.scope === null ||
      oneOf(observed.cleanup.scope, 'job cgroup process-group')) &&
    (!observed.lifecycleResolved ||
      (observed.terminal !== null &&
        observed.cleanup.complete &&
        observed.cleanup.certainty === 'proved'))
  );
}
function quiescent(record: DrainControlRecord): boolean {
  return (
    record.targets !== null &&
    record.targets.every(
      ({ observation }) =>
        observation.kind === 'observed' &&
        observation.lifecycleResolved &&
        observation.cleanup.complete &&
        observation.cleanup.certainty === 'proved',
    )
  );
}
function validRecord(
  value: unknown,
  installationId: string,
): value is DrainControlRecord {
  if (
    !keys(
      value,
      'schemaVersion candidate version budget state admission decision targets resumed lookupOnly lifecycleResolvedAt',
    ) ||
    value.schemaVersion !== 1 ||
    !candidate(value.candidate) ||
    value.candidate.identity.installationId !== installationId ||
    !exact(value.version, 1) ||
    !validPersistedBudget(value.budget) ||
    !oneOf(
      value.state,
      'stopping stopped cancelling resuming finished aborted reconciled lost',
    ) ||
    !oneOf(value.admission, 'open stopped resuming') ||
    typeof value.resumed !== 'boolean' ||
    typeof value.lookupOnly !== 'boolean' ||
    (value.lifecycleResolvedAt !== null && !exact(value.lifecycleResolvedAt))
  )
    return false;
  if (
    value.decision !== null &&
    (!keys(value.decision, 'kind version at') ||
      !oneOf(value.decision.kind, 'abort cancel finish') ||
      !exact(value.decision.version, 2) ||
      value.decision.version > value.version ||
      !iso(value.decision.at))
  )
    return false;
  if (value.targets !== null) {
    if (
      !Array.isArray(value.targets) ||
      value.targets.length > value.budget.targetCapacity ||
      !Array.from(value.targets).every(progress)
    )
      return false;
    if (
      new Set(
        value.targets.map(
          (entry: DrainTargetProgress) => entry.target.operationId,
        ),
      ).size !== value.targets.length
    )
      return false;
    if (
      value.targets.some(
        (entry: DrainTargetProgress) =>
          entry.cancellationRequested &&
          (value.decision === null ||
            (value.decision as Record<string, unknown>)['kind'] !== 'cancel'),
      )
    )
      return false;
  }
  const record = value as unknown as DrainControlRecord;
  if (record.lookupOnly) {
    if (
      record.admission !== 'open' ||
      !oneOf(record.state, 'reconciled lost aborted finished')
    )
      return false;
  } else {
    if (
      record.decision === null &&
      (record.resumed ||
        record.lifecycleResolvedAt !== null ||
        !oneOf(record.state, 'stopping stopped'))
    )
      return false;
    if (
      record.decision !== null &&
      record.targets === null &&
      !(record.decision.kind === 'abort' && record.admission === 'open')
    )
      return false;
    if (
      record.decision?.kind === 'cancel' &&
      record.lifecycleResolvedAt !== null &&
      !quiescent(record)
    )
      return false;
    if (record.resumed && record.decision === null) return false;
  }
  return Buffer.byteLength(canonical(record)) <= record.budget.recordMaxBytes;
}
/** Retained funding belongs to the record, not to a later admission configuration. */
function validPersistedBudget(value: unknown): value is DrainRecordBudget {
  if (
    !keys(
      value,
      'targetCapacity recordMaxBytes resultMaxBytes reservedStoreBytes',
    ) ||
    !exact(value.targetCapacity) ||
    !exact(value.recordMaxBytes, 1) ||
    !exact(value.resultMaxBytes, 1) ||
    !exact(value.reservedStoreBytes, 1)
  )
    return false;
  const minimum =
    DRAIN_RECORD_BASE_BYTES +
    value.targetCapacity * DRAIN_TARGET_RESERVE_BYTES +
    value.resultMaxBytes;
  return (
    exact(minimum) &&
    value.recordMaxBytes >= minimum &&
    value.reservedStoreBytes === 2 * (value.recordMaxBytes + 1) &&
    value.reservedStoreBytes + DRAIN_STORE_OVERHEAD_BYTES <=
      FORMAT_MAX_STORE_BYTES
  );
}
function immutable(
  before: DrainControlRecord,
  next: DrainControlRecord,
): boolean {
  if (
    !same(before.candidate, next.candidate) ||
    !same(before.budget, next.budget) ||
    next.lookupOnly !== before.lookupOnly ||
    (before.resumed && !next.resumed) ||
    (before.lifecycleResolvedAt !== null &&
      next.lifecycleResolvedAt !== before.lifecycleResolvedAt) ||
    (before.decision !== null
      ? !same(before.decision, next.decision)
      : next.decision !== null && next.decision.version !== next.version)
  )
    return false;
  if (before.targets !== null) {
    if (next.targets === null || before.targets.length !== next.targets.length)
      return false;
    for (let index = 0; index < before.targets.length; index++) {
      const old = before.targets[index]!;
      const updated = next.targets[index]!;
      if (
        !same(old.target, updated.target) ||
        (old.cancellationRequested && !updated.cancellationRequested)
      )
        return false;
      if (old.observation.kind === 'observed') {
        if (
          old.observation.lifecycleResolved &&
          !same(old.observation, updated.observation)
        )
          return false;
      }
    }
  }
  return true;
}

interface Envelope {
  schemaVersion: 1;
  installationId: string;
  revision: number;
  retryTimestamp: number;
  records: DrainControlRecord[];
}
interface Pending {
  readonly kind: 'record' | 'recover' | 'expire';
  readonly envelope: Envelope;
  readonly bytes: Buffer;
  readonly bank: number;
  readonly record: DrainControlRecord | null;
  readonly removed: number;
  failure: DrainFailure | null;
  flight: Promise<DrainFailure | null> | null;
}
function failure(
  code: ErrorCode,
  dimension: string,
  uncertain = false,
): DrainFailure {
  return {
    code,
    phase: 'drain',
    message: `Drain control storage ${dimension.replaceAll('-', ' ')}.`,
    retryable: uncertain || dimension === 'busy',
    certainty: uncertain ? 'uncertain' : 'proved',
    dimension: `drain.storage.${dimension}`,
    retained: null,
  };
}
function errno(value: unknown, code: string): boolean {
  return (
    typeof value === 'object' &&
    value !== null &&
    'code' in value &&
    value.code === code
  );
}

/**
 * Uses two bounded checksum snapshots, not an append log or ordinary admission slot.
 * The caller holds the installation writer lifetime; this store takes no second lock.
 * Funding is a logical storage bound, not a guarantee against external disk exhaustion.
 */
export async function openDrainControlStore(
  options: DrainStoreOptions,
): Promise<DrainControlStore> {
  checkBounds(options.bounds);
  if (
    !opaque(options.installationId) ||
    typeof options.directory !== 'string' ||
    options.directory.length === 0
  )
    throw new RangeError('Invalid drain store identity');
  return new DedicatedDrainStore({
    ...options,
    bounds: copy(options.bounds),
    io: { ...options.io },
  });
}

class DedicatedDrainStore implements DrainControlStore {
  readonly installationId: string;
  private published: Envelope;
  private bank = 1;
  private readonly handles: Array<FileHandle | null> = [null, null];
  private directoryHandle: FileHandle | null = null;
  private initialBanksRemaining = 0;
  private effectiveStoreBytes: number;
  private pending: Pending | null = null;
  private recovering: Promise<DrainResult<DrainRecovery>> | null = null;
  private brokerInstance: string | null = null;
  private ready = false;
  private closing = false;
  private closed = false;
  private closeFlight: Promise<DrainResult<void>> | null = null;

  constructor(private readonly options: DrainStoreOptions) {
    this.installationId = options.installationId;
    this.effectiveStoreBytes = options.bounds.maxStoreBytes;
    this.published = {
      schemaVersion: 1,
      installationId: this.installationId,
      revision: 0,
      retryTimestamp: 0,
      records: [],
    };
  }

  snapshot(): DrainStoreSnapshot {
    const records = this.pending?.envelope.records ?? this.published.records;
    // Deletion proposals retain the published credit until confirmed durable.
    return {
      retained: Math.max(records.length, this.published.records.length),
      reservedBytes: Math.max(
        this.reserved(records),
        this.reserved(this.published.records),
      ),
      pendingWrites: this.pending === null ? 0 : 1,
    };
  }
  lookup(requestId: string): DrainControlRecord | null {
    return copy(
      this.published.records.find(
        (record) => record.candidate.identity.requestId === requestId,
      ) ?? null,
    );
  }
  read(drainId: string): DrainControlRecord | null {
    return copy(
      this.published.records.find(
        (record) => record.candidate.identity.drainId === drainId,
      ) ?? null,
    );
  }
  recover(input: {
    brokerInstance: string;
    retryTimestampFloor: number;
  }): Promise<DrainResult<DrainRecovery>> {
    if (!opaque(input.brokerInstance) || !exact(input.retryTimestampFloor))
      return Promise.resolve({
        ok: false,
        error: failure('ARGUMENT_INVALID', 'invalid-recovery'),
      });
    input = { ...input };
    if (this.closing && this.pending?.kind !== 'recover')
      return Promise.resolve({
        ok: false,
        error: failure('BACKEND_UNAVAILABLE', 'closed'),
      });
    if (
      this.brokerInstance !== null &&
      this.brokerInstance !== input.brokerInstance
    )
      return Promise.resolve({
        ok: false,
        error: failure('DRAIN_EPOCH_STALE', 'broker-mismatch'),
      });
    if (this.recovering !== null)
      return this.recovering.then((result) =>
        result.ok && result.value.retryTimestamp < input.retryTimestampFloor
          ? this.recover(input)
          : copy(result),
      );
    if (
      this.ready &&
      this.pending === null &&
      input.retryTimestampFloor <= this.published.retryTimestamp
    )
      return Promise.resolve({ ok: true, value: this.recoveryView() });
    this.brokerInstance = input.brokerInstance;
    this.recovering = this.recoverInternal(input.retryTimestampFloor).finally(
      () => {
        this.recovering = null;
      },
    );
    return this.recovering.then(copy);
  }
  private async recoverInternal(
    floor: number,
  ): Promise<DrainResult<DrainRecovery>> {
    if (this.pending?.kind === 'recover') {
      const error = await this.flush(this.pending);
      if (error !== null) return { ok: false, error };
      const initializationError = await this.finishInitialization();
      if (initializationError !== null)
        return { ok: false, error: initializationError };
      this.ready = true;
      if (floor <= this.published.retryTimestamp)
        return { ok: true, value: this.recoveryView() };
    }
    if (this.ready) {
      if (this.pending !== null)
        return { ok: false, error: failure('CONTROL_CAPACITY', 'busy') };
      try {
        const pending = this.prepare(
          'recover',
          this.published.records,
          floor,
          null,
        );
        const error = await this.flush(pending);
        return error === null
          ? { ok: true, value: this.recoveryView() }
          : { ok: false, error };
      } catch {
        return {
          ok: false,
          error: failure('CONTROL_CAPACITY', 'checkpoint-capacity'),
        };
      }
    }
    const refusing = async (
      result: DrainResult<DrainRecovery>,
    ): Promise<DrainResult<DrainRecovery>> => {
      // A refused recovery leaves no usable store, and its creator never got one
      // to close: release the banks here instead of at the GC finalizer.
      await this.closeHandlesQuietly();
      return result;
    };
    try {
      await mkdir(this.options.directory, { recursive: true });
      const banks: Array<{ envelope: Envelope; bank: number }> = [];
      for (let index = 0; index < 2; index++) {
        let handle = this.handles[index];
        if (handle === null || handle === undefined) {
          try {
            handle = await open(
              join(this.options.directory, `drain-control.v1.${index}`),
              'r+',
            );
          } catch (cause) {
            if (!errno(cause, 'ENOENT')) throw cause;
            continue;
          }
          this.handles[index] = handle;
        }
      }
      const fresh = this.handles.every((handle): boolean => handle === null);
      if (!fresh && this.handles.some((handle) => handle === null)) {
        return refusing({
          ok: false,
          error: failure('INTERNAL', 'corrupt', true),
        });
      }
      if (fresh) {
        this.initialBanksRemaining = 2;
        for (let index = 0; index < 2; index++) {
          this.handles[index] = await open(
            join(this.options.directory, `drain-control.v1.${index}`),
            'wx+',
          );
        }
      }
      for (let index = 0; !fresh && index < 2; index++) {
        const handle = this.handles[index]!;
        const size = (await handle.stat()).size;
        if (!exact(size, HEADER_BYTES))
          return refusing({
            ok: false,
            error: failure('INTERNAL', 'corrupt', true),
          });
        if (size > Math.floor(this.options.bounds.maxStoreBytes / 2)) {
          return refusing({
            ok: false,
            error: failure('CONTROL_CAPACITY', 'recovery-capacity', true),
          });
        }
        const bytes = Buffer.alloc(size);
        let offset = 0;
        while (offset < size) {
          const { bytesRead } = await handle.read(
            bytes,
            offset,
            size - offset,
            offset,
          );
          if (bytesRead === 0) break;
          offset += bytesRead;
        }
        const envelope = offset === size ? this.decode(bytes) : null;
        // No durable witness distinguishes an interrupted write from corruption
        // of an acknowledged bank. Never fall back and overwrite that evidence.
        if (envelope === null)
          return refusing({
            ok: false,
            error: failure('INTERNAL', 'corrupt', true),
          });
        banks.push({ envelope, bank: index });
      }
      banks.sort(
        (left, right) => right.envelope.revision - left.envelope.revision,
      );
      if (
        banks.length === 2 &&
        banks[0]!.envelope.revision === banks[1]!.envelope.revision &&
        !same(banks[0]!.envelope, banks[1]!.envelope)
      )
        return refusing({
          ok: false,
          error: failure('INTERNAL', 'corrupt', true),
        });
      const selected = banks[0];
      const old = selected?.envelope ?? this.published;
      this.effectiveStoreBytes = Math.max(
        this.options.bounds.maxStoreBytes,
        this.reserved(old.records) + DRAIN_STORE_OVERHEAD_BYTES,
      );
      if (selected !== undefined) this.bank = selected.bank;
      const retryTimestamp = Math.max(old.retryTimestamp, floor);
      const records = old.records.map((record): DrainControlRecord => {
        if (record.lookupOnly) return record;
        const state =
          record.decision?.kind === 'cancel' && !quiescent(record)
            ? 'lost'
            : record.state === 'finished' || record.state === 'aborted'
              ? record.state
              : 'reconciled';
        return {
          ...record,
          version: record.version + 1,
          lookupOnly: true,
          admission: 'open',
          state,
          lifecycleResolvedAt: record.lifecycleResolvedAt ?? retryTimestamp,
        };
      });
      // Directory synchronization follows the ordinary journal's platform behavior.
      await this.syncDirectory();
      const pending = this.prepare(
        'recover',
        records,
        retryTimestamp,
        null,
        0,
        old.revision,
      );
      const error = await this.flush(pending);
      if (error !== null) return { ok: false, error };
      const initializationError = await this.finishInitialization();
      if (initializationError !== null)
        return { ok: false, error: initializationError };
      this.ready = true;
      return { ok: true, value: this.recoveryView() };
    } catch {
      return refusing({
        ok: false,
        error: failure(
          'INTERNAL',
          'recovery-failed',
          this.pending !== null || this.initialBanksRemaining !== 0,
        ),
      });
    }
  }
  private async finishInitialization(): Promise<DrainFailure | null> {
    try {
      while (this.initialBanksRemaining > 0) {
        const pending = this.prepare(
          'recover',
          this.published.records,
          this.published.retryTimestamp,
          null,
        );
        const error = await this.flush(pending);
        if (error !== null) return error;
      }
      return null;
    } catch {
      return failure('INTERNAL', 'recovery-failed', true);
    }
  }
  private async syncDirectory(): Promise<void> {
    let handle: FileHandle;
    try {
      handle =
        this.directoryHandle ?? (await open(this.options.directory, 'r'));
      this.directoryHandle = handle;
    } catch (cause) {
      if (
        process.platform === 'win32' &&
        (errno(cause, 'EPERM') ||
          errno(cause, 'EACCES') ||
          errno(cause, 'EISDIR'))
      )
        return;
      throw cause;
    }
    try {
      await handle.sync();
    } catch (cause) {
      if (
        !errno(cause, 'EINVAL') &&
        !errno(cause, 'ENOTSUP') &&
        !(process.platform === 'win32' && errno(cause, 'EPERM'))
      )
        throw cause;
    } finally {
      await handle.close();
      this.directoryHandle = null;
    }
  }
  private decode(bytes: Buffer): Envelope | null {
    try {
      if (
        bytes.length < HEADER_BYTES ||
        !bytes.subarray(0, 8).equals(MAGIC) ||
        bytes.readUInt32BE(8) !== bytes.length - HEADER_BYTES ||
        !bytes
          .subarray(12, 44)
          .equals(
            createHash('sha256').update(bytes.subarray(HEADER_BYTES)).digest(),
          )
      )
        return null;
      const envelope: unknown = JSON.parse(
        bytes.subarray(HEADER_BYTES).toString('utf8'),
      );
      if (
        !keys(
          envelope,
          'schemaVersion installationId revision retryTimestamp records',
        ) ||
        envelope.schemaVersion !== 1 ||
        envelope.installationId !== this.installationId ||
        !exact(envelope.revision, 1) ||
        !exact(envelope.retryTimestamp) ||
        !Array.isArray(envelope.records) ||
        !envelope.records.every((record) =>
          validRecord(record, this.installationId),
        )
      )
        return null;
      const records = envelope.records as DrainControlRecord[];
      if (
        new Set(records.map((record) => record.candidate.identity.drainId))
          .size !== records.length ||
        new Set(records.map((record) => record.candidate.identity.requestId))
          .size !== records.length ||
        this.reserved(records) + DRAIN_STORE_OVERHEAD_BYTES >
          FORMAT_MAX_STORE_BYTES
      )
        return null;
      return envelope as unknown as Envelope;
    } catch {
      return null;
    }
  }
  reserve(
    input: DrainBeginCandidate,
    budget: DrainRecordBudget,
  ): Promise<DrainStoreWrite> {
    try {
      if (
        this.pending?.kind === 'record' &&
        this.pending.record !== null &&
        same(this.pending.record.candidate, input) &&
        same(this.pending.record.budget, budget) &&
        this.pending.record.version === 1
      )
        return this.recordResult(this.pending);
      const unavailable = this.writable();
      if (unavailable !== null)
        return Promise.resolve({ kind: 'rejected', error: unavailable });
      if (
        !candidate(input) ||
        input.identity.installationId !== this.installationId ||
        input.identity.brokerInstance !== this.brokerInstance
      )
        return Promise.resolve({
          kind: 'rejected',
          error: failure('ARGUMENT_INVALID', 'invalid-candidate'),
        });
      if (
        !keys(
          budget,
          'targetCapacity recordMaxBytes resultMaxBytes reservedStoreBytes',
        ) ||
        !exact(budget.targetCapacity) ||
        !same(
          budget,
          drainRecordBudget(this.options.bounds, budget.targetCapacity),
        )
      )
        return Promise.resolve({
          kind: 'rejected',
          error: failure('CONTROL_CAPACITY', 'underfunded'),
        });
      const retained = this.published.records.find(
        (record) =>
          record.candidate.identity.requestId === input.identity.requestId ||
          record.candidate.identity.drainId === input.identity.drainId,
      );
      if (retained !== undefined)
        return Promise.resolve(
          same(retained.candidate, input) && same(retained.budget, budget)
            ? this.committed(retained)
            : {
                kind: 'rejected',
                error: failure('REQUEST_CONFLICT', 'identity-conflict'),
              },
        );
      if (
        this.published.records.length >= this.options.bounds.maxRecords ||
        this.reserved(this.published.records) +
          budget.reservedStoreBytes +
          DRAIN_STORE_OVERHEAD_BYTES >
          this.options.bounds.maxStoreBytes
      )
        return Promise.resolve({
          kind: 'rejected',
          error: failure('CONTROL_CAPACITY', 'capacity'),
        });
      if (
        input.requestIdTimestamp <
        this.published.retryTimestamp - this.options.bounds.requestRetentionMs
      )
        return Promise.resolve({
          kind: 'rejected',
          error: failure('REQUEST_EXPIRED', 'expired-request'),
        });
      const record: DrainControlRecord = copy({
        schemaVersion: 1,
        candidate: input,
        budget,
        version: 1,
        state: 'stopping',
        admission: 'open',
        decision: null,
        targets: null,
        resumed: false,
        lookupOnly: false,
        lifecycleResolvedAt: null,
      });
      const pending = this.prepare(
        'record',
        [...this.published.records, record],
        Math.max(
          this.published.retryTimestamp,
          input.anchor.retryTimestamp,
          input.requestIdTimestamp,
        ),
        record,
      );
      return this.recordResult(pending);
    } catch {
      return Promise.resolve({
        kind: 'rejected',
        error: failure('CONTROL_CAPACITY', 'invalid-reservation'),
      });
    }
  }
  put(
    expected: DrainRecordExpectation,
    next: DrainControlRecord,
    retryTimestamp: number,
  ): Promise<DrainStoreWrite> {
    try {
      if (
        this.pending?.kind === 'record' &&
        this.pending.record !== null &&
        same(this.pending.record, next) &&
        same(this.pending.record.candidate.identity, expected.identity) &&
        this.pending.record.version === expected.version + 1 &&
        exact(retryTimestamp)
      )
        return this.recordResult(this.pending);
      const unavailable = this.writable();
      if (unavailable !== null)
        return Promise.resolve({ kind: 'rejected', error: unavailable });
      if (
        !keys(expected, 'identity version') ||
        !identity(expected.identity) ||
        !exact(expected.version, 1) ||
        !exact(retryTimestamp)
      )
        return Promise.resolve({
          kind: 'rejected',
          error: failure('ARGUMENT_INVALID', 'invalid-cas'),
        });
      const before = this.published.records.find(
        (record) =>
          record.candidate.identity.drainId === expected.identity.drainId,
      );
      if (before === undefined)
        return Promise.resolve({
          kind: 'rejected',
          error: failure('DRAIN_UNKNOWN', 'unknown'),
        });
      if (
        before.lookupOnly ||
        expected.identity.brokerInstance !== this.brokerInstance
      )
        return Promise.resolve({
          kind: 'rejected',
          error: failure('DRAIN_EPOCH_STALE', 'stale-epoch'),
        });
      if (
        !same(before.candidate.identity, expected.identity) ||
        before.version !== expected.version ||
        next.version !== before.version + 1 ||
        !validRecord(next, this.installationId) ||
        !immutable(before, next)
      )
        return Promise.resolve({
          kind: 'rejected',
          error: failure('REQUEST_CONFLICT', 'cas-conflict'),
        });
      const record = copy(next);
      const pending = this.prepare(
        'record',
        this.published.records.map((entry) =>
          entry === before ? record : entry,
        ),
        Math.max(this.published.retryTimestamp, retryTimestamp),
        record,
      );
      return this.recordResult(pending);
    } catch {
      return Promise.resolve({
        kind: 'rejected',
        error: failure('ARGUMENT_INVALID', 'invalid-record'),
      });
    }
  }
  reconcile(id: DrainIdentity): Promise<DrainStoreWrite> {
    if (!identity(id))
      return Promise.resolve({
        kind: 'rejected',
        error: failure('ARGUMENT_INVALID', 'invalid-identity'),
      });
    const pending = this.pending;
    if (pending !== null) {
      if (
        pending.kind !== 'record' ||
        pending.record === null ||
        !same(pending.record.candidate.identity, id)
      )
        return Promise.resolve({
          kind: 'rejected',
          error: failure('REQUEST_CONFLICT', 'pending-identity-conflict'),
        });
      return this.recordResult(pending);
    }
    const retained = this.published.records.find((record) =>
      same(record.candidate.identity, id),
    );
    return Promise.resolve(
      retained === undefined
        ? { kind: 'rejected', error: failure('DRAIN_UNKNOWN', 'unknown') }
        : this.committed(retained),
    );
  }
  async expire(retryTimestamp: number): Promise<DrainResult<number>> {
    if (!exact(retryTimestamp))
      return {
        ok: false,
        error: failure('ARGUMENT_INVALID', 'invalid-checkpoint'),
      };
    if (this.pending?.kind === 'expire') {
      const pending = this.pending;
      const error = await this.flush(pending);
      if (error !== null) return { ok: false, error };
      if (retryTimestamp <= pending.envelope.retryTimestamp)
        return { ok: true, value: pending.removed };
      const advanced = await this.expire(retryTimestamp);
      return advanced.ok
        ? { ok: true, value: pending.removed + advanced.value }
        : advanced;
    }
    const unavailable = this.writable();
    if (unavailable !== null) return { ok: false, error: unavailable };
    const timestamp = Math.max(this.published.retryTimestamp, retryTimestamp);
    const records = this.published.records.filter(
      (record) =>
        record.lifecycleResolvedAt === null ||
        record.admission !== 'open' ||
        (!record.lookupOnly && record.decision === null) ||
        timestamp -
          Math.max(
            record.candidate.requestIdTimestamp,
            record.lifecycleResolvedAt,
          ) <
          this.options.bounds.requestRetentionMs,
    );
    const removed = this.published.records.length - records.length;
    if (removed === 0 && timestamp === this.published.retryTimestamp)
      return { ok: true, value: 0 };
    try {
      const pending = this.prepare('expire', records, timestamp, null, removed);
      const error = await this.flush(pending);
      return error === null
        ? { ok: true, value: removed }
        : { ok: false, error };
    } catch {
      return {
        ok: false,
        error: failure('CONTROL_CAPACITY', 'checkpoint-capacity'),
      };
    }
  }
  close(): Promise<DrainResult<void>> {
    if (this.closeFlight !== null) return this.closeFlight;
    this.closing = true;
    this.closeFlight = this.closeInternal().finally(() => {
      this.closeFlight = null;
    });
    return this.closeFlight;
  }
  /** Release the banks and the directory after recovery refuses the store. */
  private async closeHandlesQuietly(): Promise<void> {
    for (let index = 0; index < this.handles.length; index += 1) {
      const handle = this.handles[index];
      if (handle === null || handle === undefined) continue;
      try {
        await (this.options.io?.close?.(handle) ?? handle.close());
      } catch {
        // The refusal is already the reported outcome; a close failure here has
        // no second owner to report to.
      }
      this.handles[index] = null;
    }
    if (this.directoryHandle !== null) {
      try {
        await this.directoryHandle.close();
      } catch {
        // Same reasoning as above.
      }
      this.directoryHandle = null;
    }
  }
  private async closeInternal(): Promise<DrainResult<void>> {
    if (this.closed) return { ok: true, value: undefined };
    await this.recovering;
    if (this.pending?.flight !== null && this.pending?.flight !== undefined)
      await this.pending.flight;
    if (this.pending !== null)
      return {
        ok: false,
        error:
          this.pending.failure ?? failure('INTERNAL', 'pending-write', true),
      };
    let failed = false;
    if (this.directoryHandle !== null) {
      try {
        await this.directoryHandle.close();
        this.directoryHandle = null;
      } catch {
        failed = true;
      }
    }
    for (let index = 0; index < this.handles.length; index++) {
      const handle = this.handles[index];
      if (handle === null || handle === undefined) continue;
      try {
        await (this.options.io?.close?.(handle) ?? handle.close());
        this.handles[index] = null;
      } catch {
        failed = true;
      }
    }
    if (failed)
      return { ok: false, error: failure('INTERNAL', 'close-failed', true) };
    this.closed = true;
    return { ok: true, value: undefined };
  }
  private writable(): DrainFailure | null {
    return this.closing
      ? failure('BACKEND_UNAVAILABLE', 'closed')
      : !this.ready
        ? failure('BACKEND_UNAVAILABLE', 'not-recovered')
        : this.pending !== null
          ? failure('CONTROL_CAPACITY', 'busy')
          : null;
  }
  private reserved(records: readonly DrainControlRecord[]): number {
    return records.reduce(
      (sum, record) => sum + record.budget.reservedStoreBytes,
      0,
    );
  }
  private recoveryView(): DrainRecovery {
    return copy({
      records: this.published.records,
      retryTimestamp: this.published.retryTimestamp,
    });
  }
  private committed(record: DrainControlRecord): DrainStoreWrite {
    return {
      kind: 'committed',
      commit: {
        record: copy(record),
        retryTimestamp: this.published.retryTimestamp,
      },
    };
  }
  private prepare(
    kind: Pending['kind'],
    records: DrainControlRecord[],
    retryTimestamp: number,
    record: DrainControlRecord | null,
    removed = 0,
    revision = this.published.revision,
  ): Pending {
    if (
      this.pending !== null ||
      !exact(revision + 1, 1) ||
      !exact(retryTimestamp) ||
      !records.every((entry) => validRecord(entry, this.installationId)) ||
      this.reserved(records) + DRAIN_STORE_OVERHEAD_BYTES >
        this.effectiveStoreBytes
    )
      throw new RangeError('Drain snapshot cannot be funded');
    const envelope: Envelope = {
      schemaVersion: 1,
      installationId: this.installationId,
      revision: revision + 1,
      retryTimestamp,
      records,
    };
    const payload = Buffer.from(canonical(envelope));
    if (
      payload.length + HEADER_BYTES >
      Math.floor(this.effectiveStoreBytes / 2)
    )
      throw new RangeError('Drain snapshot exceeds its bank');
    const bytes = Buffer.alloc(HEADER_BYTES + payload.length);
    MAGIC.copy(bytes);
    bytes.writeUInt32BE(payload.length, 8);
    createHash('sha256').update(payload).digest().copy(bytes, 12);
    payload.copy(bytes, HEADER_BYTES);
    const pending: Pending = {
      kind,
      envelope,
      bytes,
      bank: 1 - this.bank,
      record,
      removed,
      failure: null,
      flight: null,
    };
    this.pending = pending;
    return pending;
  }
  private async recordResult(pending: Pending): Promise<DrainStoreWrite> {
    const error = await this.flush(pending);
    return error === null
      ? {
          kind: 'committed',
          commit: {
            record: copy(pending.record!),
            retryTimestamp: pending.envelope.retryTimestamp,
          },
        }
      : { kind: 'uncertain', record: copy(pending.record), error: copy(error) };
  }
  private flush(pending: Pending): Promise<DrainFailure | null> {
    if (pending.flight !== null) return pending.flight;
    pending.flight = this.write(pending).finally(() => {
      pending.flight = null;
    });
    return pending.flight;
  }
  private async write(pending: Pending): Promise<DrainFailure | null> {
    let stage = 'write-failed';
    try {
      const handle = this.handles[pending.bank];
      if (handle === null || handle === undefined)
        throw new Error('Drain bank unavailable');
      let offset = 0;
      while (offset < pending.bytes.length) {
        const remaining = pending.bytes.subarray(offset);
        const written =
          this.options.io?.write === undefined
            ? (await handle.write(remaining, 0, remaining.length, offset))
                .bytesWritten
            : await this.options.io.write(handle, remaining, offset);
        if (!exact(written, 1) || written > remaining.length)
          throw new Error('Drain write made invalid progress');
        offset += written;
      }
      await handle.truncate(pending.bytes.length);
      stage = 'sync-failed';
      await (this.options.io?.sync?.(handle) ?? handle.sync());
      this.published = pending.envelope;
      this.bank = pending.bank;
      this.pending = null;
      if (this.initialBanksRemaining > 0) this.initialBanksRemaining--;
      return null;
    } catch {
      pending.failure = failure('INTERNAL', stage, true);
      return pending.failure;
    }
  }
}
