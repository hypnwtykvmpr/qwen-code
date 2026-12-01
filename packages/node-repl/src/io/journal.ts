/**
 * @license
 * SPDX-License-Identifier: Apache-2.0
 */

/**
 * Bounded append-only journal for durable admission records.
 *
 * Frame: 32-bit big-endian payload length, 32-bit CRC32 of the payload, then
 * the UTF-8 JSON payload. A commit point is one complete frame followed by an
 * asynchronous fsync. Replay stops at an incomplete tail frame, preserves the
 * torn bytes in a quarantine file, and then truncates the live journal. A
 * complete frame with a bad checksum or invalid shape is fatal corruption.
 *
 * Startup discovery is synchronous and bounded before readiness. Steady-state
 * append, sync, compaction, expiry and uncertainty-marker writes use async fs
 * operations, so a disk stall does not block unrelated broker controls.
 */

import {
  chmodSync,
  closeSync,
  constants as fsConstants,
  fsyncSync,
  fstatSync,
  lstatSync,
  mkdirSync,
  openSync,
  readFileSync,
  readSync,
  readdirSync,
  realpathSync,
  statSync,
  ftruncateSync,
  unlinkSync,
  writeFileSync,
  writeSync,
  promises as fsPromises,
} from 'node:fs';
import type { FileHandle } from 'node:fs/promises';
import { createHash, randomBytes } from 'node:crypto';
import { createSocket } from 'node:dgram';
import type { Socket } from 'node:dgram';
import { join } from 'node:path';

import { isExactU64, isOwner, isPlainObject } from './validation.js';
import type {
  AdmissionKind,
  AdmissionPhase,
  AdmissionRecord,
  ReservationPlan,
} from './admission-types.js';
import type { RetryTimestamp } from './types.js';

export const JOURNAL_FILE_NAME = 'journal.log';
export const JOURNAL_LOCK_FILE_NAME = 'journal.lock';
const LEGACY_CONTROL_FILE_NAME = 'control.log';
const UNCERTAIN_PREFIX = 'uncertain-';
const UNCERTAIN_SUFFIX = '.json';
const LOCK_PORT_BASE = 20_000;
const LOCK_PORT_SPAN = 20_000;
const LOCK_PORT_CANDIDATES = 16;
/** One sweep: send once, retransmit at half the budget, give up at the budget. */
const LOCK_PROBE_MS = 100;
const LOCK_PROBE_WIRE = 'JOURNAL-OWNER-PROBE';
const LOCK_OWNER_PREFIX = 'JOURNAL-OWNER ';

/**
 * Deterministic, distinct candidates for one installation identity. Every
 * process that resolves the same identity directory derives the same list, so
 * a same-identity owner is found wherever it sits.
 */
function deriveLockPorts(identity: string): number[] {
  const ports: number[] = [];
  for (let salt = 0; ports.length < LOCK_PORT_CANDIDATES; salt += 1) {
    const digest = createHash('sha256')
      .update(`${salt}:${identity}`)
      .digest()
      .readUInt32BE(0);
    const port = LOCK_PORT_BASE + (digest % LOCK_PORT_SPAN);
    if (!ports.includes(port)) ports.push(port);
  }
  return ports;
}

type LockReason =
  | 'in-process-owner'
  | 'release-not-complete'
  | 'owner-elsewhere'
  | 'foreign-occupant'
  | 'unverified-occupant';

interface LockOwnerAnswer {
  readonly identityHash: string;
  readonly instanceId: string;
  /** Claim mint time; the oldest live claim owns the installation. */
  readonly openedAt: number;
}

interface LockSweepResult {
  readonly index: number;
  readonly owner: LockOwnerAnswer | null;
}

function posixEuid(fallback: number): number {
  const proc = process as NodeJS.Process & {
    geteuid?: () => number;
  };
  return typeof proc.geteuid === 'function'
    ? proc.geteuid()
    : typeof process.getuid === 'function'
      ? process.getuid()
      : fallback;
}

export function securePosixDirectory(directory: string): void {
  mkdirSync(directory, { recursive: true, mode: 0o700 });
  if (process.platform === 'win32') return;
  const stats = lstatSync(directory);
  const uid = posixEuid(stats.uid);
  if (!stats.isDirectory() || stats.isSymbolicLink() || stats.uid !== uid) {
    throw new JournalError(
      'installation-locked',
      'journal directory is not an owned private directory',
      { directory },
    );
  }
  if ((stats.mode & 0o777) !== 0o700) {
    chmodSync(directory, 0o700);
  }
  const verified = lstatSync(directory);
  if (
    !verified.isDirectory() ||
    verified.isSymbolicLink() ||
    verified.uid !== uid ||
    (verified.mode & 0o777) !== 0o700
  ) {
    throw new JournalError(
      'installation-locked',
      'journal directory could not be verified as private',
      { directory },
    );
  }
}

function verifyJournalFileIdentity(
  path: string,
  opened: {
    dev: number;
    ino: number;
    mode: number;
    uid: number;
    nlink: number;
    isFile(): boolean;
  },
): void {
  const pathStats = lstatSync(path);
  if (pathStats.dev !== opened.dev || pathStats.ino !== opened.ino) {
    throw new JournalError(
      'corrupt-journal',
      'journal file changed while it was opened',
      { file: JOURNAL_FILE_NAME },
    );
  }
  if (process.platform === 'win32') return;
  const uid = posixEuid(opened.uid);
  if (
    !opened.isFile() ||
    opened.nlink !== 1 ||
    opened.uid !== uid ||
    (opened.mode & 0o777) !== 0o600
  ) {
    throw new JournalError(
      'corrupt-journal',
      'journal file is not an owned private regular file',
      { file: JOURNAL_FILE_NAME },
    );
  }
}

function normalizeJournalFile(path: string): void {
  let stats;
  try {
    stats = lstatSync(path);
  } catch (error) {
    if ((error as NodeJS.ErrnoException).code === 'ENOENT') return;
    throw error;
  }
  if (process.platform === 'win32') return;
  const uid = posixEuid(stats.uid);
  if (!stats.isFile() || stats.isSymbolicLink() || stats.uid !== uid) {
    throw new JournalError(
      'corrupt-journal',
      'journal path is not an owned regular file',
      { file: JOURNAL_FILE_NAME },
    );
  }
  if ((stats.mode & 0o777) !== 0o600) chmodSync(path, 0o600);
}

export type JournalErrorCode =
  | 'installation-locked'
  | 'journal-too-large'
  | 'corrupt-journal'
  | 'frame-too-large'
  | 'write-failed'
  | 'sync-failed'
  | 'writes-poisoned'
  | 'compact-failed'
  | 'unsupported-journal-format'
  | 'closed';

export class JournalError extends Error {
  readonly code: JournalErrorCode;
  readonly detail: Readonly<Record<string, unknown>>;

  constructor(
    code: JournalErrorCode,
    message: string,
    detail: Readonly<Record<string, unknown>> = {},
    options?: ErrorOptions,
  ) {
    super(message, options);
    this.name = 'JournalError';
    this.code = code;
    this.detail = detail;
  }
}

export interface JournalRecovery {
  readonly tornTailBytes: number;
  readonly quarantinedTailFile: string | null;
  readonly discardedTempFiles: number;
  readonly discardedUncertainMarkers: number;
  readonly uncertainRecords: number;
  readonly directorySyncSupported: boolean;
}

export interface JournalOptions {
  readonly directory: string;
  readonly maxFrameBytes?: number;
  readonly maxJournalBytes?: number;
  readonly compactAtBytes?: number;
  /** Development fault probe; awaited after a frame write and before sync. */
  readonly beforeSync?: () => void | Promise<void>;
  /**
   * Development fault probe; awaited after the pre-bind owner sweep and before
   * binding. It exists so two simultaneous openers can be made deterministic.
   */
  readonly beforeLockBind?: () => void | Promise<void>;
  readonly now?: () => number;
}

export interface JournalOpenResult {
  readonly records: readonly AdmissionRecord[];
  readonly uncertain: readonly AdmissionRecord[];
  readonly retryTimestamp: RetryTimestamp;
  readonly recovery: JournalRecovery;
}

interface PutEntry {
  readonly v: 1;
  readonly t: RetryTimestamp;
  readonly put: AdmissionRecord;
}

interface DropEntry {
  readonly v: 1;
  readonly t: RetryTimestamp;
  readonly drop: readonly string[];
}

interface RetryEntry {
  readonly v: 1;
  readonly t: RetryTimestamp;
  readonly retry: RetryTimestamp;
}

type JournalEntry = PutEntry | DropEntry | RetryEntry;

interface UncertainEvidence {
  readonly v: 1;
  readonly record: AdmissionRecord;
  readonly checksum: string;
}

const MAX_DROP_IDS_PER_FRAME = 4096;
const MAX_UNCERTAIN_MARKERS = 100_000;
const KINDS: ReadonlySet<string> = new Set<AdmissionKind>([
  'session',
  'evaluation',
  'operation',
  'endpoint',
  'drain',
]);
const PHASES: ReadonlySet<string> = new Set<AdmissionPhase>([
  'admitted',
  'started',
  'terminal',
  'lost',
]);

const CRC_TABLE = (() => {
  const table = new Uint32Array(256);
  for (let index = 0; index < 256; index += 1) {
    let value = index;
    for (let bit = 0; bit < 8; bit += 1) {
      value = (value & 1) === 1 ? 0xedb88320 ^ (value >>> 1) : value >>> 1;
    }
    table[index] = value >>> 0;
  }
  return table;
})();

function crc32(bytes: Uint8Array): number {
  let crc = 0xffffffff;
  for (const byte of bytes) {
    crc = CRC_TABLE[(crc ^ byte) & 0xff] ^ (crc >>> 8);
  }
  return (crc ^ 0xffffffff) >>> 0;
}

function sha256(value: string): string {
  return createHash('sha256').update(value, 'utf8').digest('hex');
}

function isReservationPlan(value: unknown): value is ReservationPlan {
  if (!isPlainObject(value)) {
    return false;
  }
  return Object.entries(value).every(
    ([key, amount]) => key.length > 0 && isExactU64(amount),
  );
}

function isAdmissionRecord(value: unknown): value is AdmissionRecord {
  if (!isPlainObject(value)) {
    return false;
  }
  const record = value as unknown as Partial<AdmissionRecord>;
  if (
    typeof record.requestId !== 'string' ||
    record.requestId.length === 0 ||
    typeof record.kind !== 'string' ||
    !KINDS.has(record.kind) ||
    typeof record.canonicalHash !== 'string' ||
    record.canonicalHash.length === 0 ||
    !(record.owner === null || isOwner(record.owner)) ||
    !(
      record.workerIncarnation === null ||
      typeof record.workerIncarnation === 'string'
    ) ||
    !(record.configVersion === null || isExactU64(record.configVersion)) ||
    !isPlainObject(record.lookup) ||
    record.lookup.lookupKind !== record.kind ||
    !isReservationPlan(record.reservations) ||
    !isExactU64(record.version) ||
    typeof record.phase !== 'string' ||
    !PHASES.has(record.phase) ||
    !isExactU64(record.requestIdTimestamp) ||
    !isExactU64(record.admittedAt) ||
    !(
      record.lifecycleResolvedAt === null ||
      isExactU64(record.lifecycleResolvedAt)
    ) ||
    typeof record.reservationsReleased !== 'boolean'
  ) {
    return false;
  }
  return true;
}

function isEntry(value: unknown): value is JournalEntry {
  if (!isPlainObject(value)) {
    return false;
  }
  const entry = value as unknown as Partial<JournalEntry>;
  if (entry.v !== 1 || !isExactU64(entry.t)) {
    return false;
  }
  const hasPut = 'put' in entry;
  const hasDrop = 'drop' in entry;
  const hasRetry = 'retry' in entry;
  if (Number(hasPut) + Number(hasDrop) + Number(hasRetry) !== 1) {
    return false;
  }
  if (hasPut) {
    return isAdmissionRecord((entry as Partial<PutEntry>).put);
  }
  if (hasRetry) {
    return isExactU64((entry as Partial<RetryEntry>).retry);
  }
  const drop = (entry as Partial<DropEntry>).drop;
  return (
    Array.isArray(drop) &&
    drop.length <= MAX_DROP_IDS_PER_FRAME &&
    drop.every((id) => typeof id === 'string' && id.length > 0)
  );
}

function encodeFrame(entry: JournalEntry, maxFrameBytes: number): Buffer {
  const payload = Buffer.from(JSON.stringify(entry), 'utf8');
  if (payload.length > maxFrameBytes) {
    throw new JournalError(
      'frame-too-large',
      'journal entry exceeds the configured frame bound',
      { payloadBytes: payload.length, maxFrameBytes },
    );
  }
  const frame = Buffer.allocUnsafe(8 + payload.length);
  frame.writeUInt32BE(payload.length, 0);
  frame.writeUInt32BE(crc32(payload), 4);
  payload.copy(frame, 8);
  return frame;
}

function uncertainMarkerName(requestId: string): string {
  return `${UNCERTAIN_PREFIX}${sha256(requestId).slice(0, 32)}${UNCERTAIN_SUFFIX}`;
}

export class JournalStore {
  readonly directory: string;
  private readonly lockIdentity: string;
  readonly journalPath: string;
  readonly lockPath: string;

  private readonly maxFrameBytes: number;
  private readonly maxJournalBytes: number;
  private readonly compactAtBytes: number;
  private readonly beforeSync: (() => void | Promise<void>) | undefined;
  private readonly beforeLockBind: (() => void | Promise<void>) | undefined;
  private readonly now: () => number;

  private appendHandle: FileHandle | null = null;
  /**
   * Set when a failed append could not be rolled back to the last proven
   * length with proven durability. While poisoned, no further write may be
   * attempted: the physical tail is unknown, so anything appended could be
   * framed against torn bytes and falsely read back as durable.
   */
  private writesPoisoned = false;
  private lockSocket: Socket | null = null;
  private lockInstance: string | null = null;
  private lockLost = false;
  private lockPortNumber: number | null = null;
  private static readonly openingIdentities = new Set<string>();
  private static readonly activePorts = new Map<
    number,
    { readonly state: 'open' | 'closing'; readonly identityHash: string }
  >();
  private openResult: JournalOpenResult | null = null;
  private pendingWrites = new Set<Promise<unknown>>();
  /** One mutation at a time: appends, drops, markers and compaction. */
  private tail: Promise<void> = Promise.resolve();
  private closed = false;
  private bytes = 0;
  private compactedBytes = 0;

  recovery: JournalRecovery = {
    tornTailBytes: 0,
    quarantinedTailFile: null,
    discardedTempFiles: 0,
    discardedUncertainMarkers: 0,
    uncertainRecords: 0,
    directorySyncSupported: true,
  };

  private constructor(options: JournalOptions) {
    securePosixDirectory(options.directory);
    const canonical = realpathSync(options.directory);
    this.directory = canonical;
    const stats = statSync(canonical);
    if (
      Number.isInteger(stats.dev) &&
      Number.isInteger(stats.ino) &&
      stats.ino !== 0
    ) {
      this.lockIdentity = `dev:${stats.dev}:ino:${stats.ino}`;
    } else if (process.platform === 'win32' || process.platform === 'darwin') {
      this.lockIdentity = canonical.toLowerCase();
    } else {
      this.lockIdentity = canonical;
    }
    this.journalPath = join(this.directory, JOURNAL_FILE_NAME);
    this.lockPath = join(this.directory, JOURNAL_LOCK_FILE_NAME);
    this.maxFrameBytes = options.maxFrameBytes ?? 262_144;
    this.maxJournalBytes = options.maxJournalBytes ?? 268_435_456;
    this.compactAtBytes = options.compactAtBytes ?? 8_388_608;
    if (
      !Number.isSafeInteger(this.maxFrameBytes) ||
      this.maxFrameBytes < 1 ||
      this.maxFrameBytes > 0xffff_ffff
    ) {
      throw new RangeError(
        'maxFrameBytes must be a positive 32-bit frame length',
      );
    }
    if (
      !Number.isSafeInteger(this.maxJournalBytes) ||
      this.maxJournalBytes < 1
    ) {
      throw new RangeError('maxJournalBytes must be a positive exact integer');
    }
    this.beforeSync = options.beforeSync;
    this.beforeLockBind = options.beforeLockBind;
    this.now = options.now ?? Date.now;
  }

  static async open(options: JournalOptions): Promise<JournalStore> {
    const store = new JournalStore(options);
    if (JournalStore.openingIdentities.has(store.lockIdentity)) {
      throw store.lockRefusal('in-process-owner', {
        identityHash: store.installationIdentityHash(),
      });
    }
    // Reserve the identity until acquisition publishes the bound port.
    JournalStore.openingIdentities.add(store.lockIdentity);
    try {
      await store.acquireLock();
    } finally {
      JournalStore.openingIdentities.delete(store.lockIdentity);
    }
    try {
      store.openResult = store.load();
    } catch (error) {
      await store.close();
      throw error;
    }
    return store;
  }

  get loaded(): JournalOpenResult {
    if (this.openResult === null) {
      throw new Error('journal is not open');
    }
    return this.openResult;
  }

  load(): JournalOpenResult {
    try {
      if (statSync(join(this.directory, LEGACY_CONTROL_FILE_NAME)).size > 0) {
        throw new JournalError(
          'unsupported-journal-format',
          'the retired two-log development format requires explicit migration; journal files are unchanged',
          { file: LEGACY_CONTROL_FILE_NAME },
        );
      }
    } catch (error) {
      if ((error as NodeJS.ErrnoException).code !== 'ENOENT') throw error;
    }
    const discardedTempFiles = this.removeTempFiles();
    let buffer: Buffer;
    let startupFd: number | undefined;
    normalizeJournalFile(this.journalPath);
    try {
      const stat = statSync(this.journalPath);
      if (stat.size > this.maxJournalBytes) {
        throw new JournalError(
          'journal-too-large',
          'journal exceeds the configured byte bound',
          { bytes: stat.size, maxJournalBytes: this.maxJournalBytes },
        );
      }
      const noFollow = fsConstants.O_NOFOLLOW ?? 0;
      startupFd = openSync(
        this.journalPath,
        fsConstants.O_RDWR | (process.platform === 'win32' ? 0 : noFollow),
      );
      try {
        const opened = fstatSync(startupFd);
        verifyJournalFileIdentity(this.journalPath, opened);
        if (opened.size > this.maxJournalBytes) {
          throw new JournalError(
            'journal-too-large',
            'journal exceeds the configured byte bound',
            { bytes: opened.size, maxJournalBytes: this.maxJournalBytes },
          );
        }
        buffer = Buffer.alloc(opened.size);
        let read = 0;
        while (read < buffer.length) {
          const count = readSync(
            startupFd,
            buffer,
            read,
            buffer.length - read,
            read,
          );
          if (count <= 0) {
            throw new JournalError(
              'corrupt-journal',
              'journal changed while it was read',
              { file: JOURNAL_FILE_NAME },
            );
          }
          read += count;
        }
      } catch (error) {
        if (startupFd !== undefined) {
          closeSync(startupFd);
          startupFd = undefined;
        }
        throw error;
      }
    } catch (error) {
      if ((error as NodeJS.ErrnoException).code === 'ENOENT') {
        buffer = Buffer.alloc(0);
      } else {
        throw error;
      }
    }

    const records = new Map<string, AdmissionRecord>();
    let retryTimestamp = 0;
    let offset = 0;
    let tornTailBytes = 0;
    let quarantinedTailFile: string | null = null;
    try {
      while (offset < buffer.length) {
        const remaining = buffer.length - offset;
        if (remaining < 8) {
          tornTailBytes = remaining;
          break;
        }
        const payloadLength = buffer.readUInt32BE(offset);
        const expectedCrc = buffer.readUInt32BE(offset + 4);
        if (payloadLength > this.maxFrameBytes) {
          throw new JournalError(
            'corrupt-journal',
            'journal frame declares an over-bound payload length',
            { offset, payloadLength, maxFrameBytes: this.maxFrameBytes },
          );
        }
        if (remaining - 8 < payloadLength) {
          tornTailBytes = remaining;
          break;
        }
        const payload = buffer.subarray(offset + 8, offset + 8 + payloadLength);
        if (crc32(payload) !== expectedCrc) {
          throw new JournalError(
            'corrupt-journal',
            'journal frame checksum mismatch',
            { offset, payloadLength },
          );
        }
        let parsed: unknown;
        try {
          parsed = JSON.parse(payload.toString('utf8')) as unknown;
        } catch (error) {
          throw new JournalError(
            'corrupt-journal',
            'journal frame is not valid JSON',
            { offset },
            { cause: error },
          );
        }
        if (!isEntry(parsed)) {
          throw new JournalError(
            'corrupt-journal',
            'journal frame has an invalid shape',
            { offset },
          );
        }
        retryTimestamp = Math.max(retryTimestamp, parsed.t);
        if ('put' in parsed) {
          records.set(parsed.put.requestId, parsed.put);
          retryTimestamp = Math.max(retryTimestamp, parsed.put.admittedAt);
        } else if ('drop' in parsed) {
          for (const requestId of parsed.drop) {
            records.delete(requestId);
          }
        } else {
          retryTimestamp = Math.max(retryTimestamp, parsed.retry);
        }
        offset += 8 + payloadLength;
      }

      if (tornTailBytes > 0) {
        quarantinedTailFile = this.quarantineTail(buffer.subarray(offset));
        // The truncation acts on the verified startup handle itself: a path
        // swap after verification cannot redirect the repair onto another file.
        if (startupFd !== undefined) {
          ftruncateSync(startupFd, offset);
        }
      }
    } finally {
      if (startupFd !== undefined) {
        closeSync(startupFd);
        startupFd = undefined;
      }
    }
    this.bytes = offset;

    const uncertain = this.loadUncertain(records);
    this.recovery = {
      tornTailBytes,
      quarantinedTailFile,
      discardedTempFiles,
      discardedUncertainMarkers: uncertain.discarded,
      uncertainRecords: uncertain.records.length,
      directorySyncSupported: this.recovery.directorySyncSupported,
    };

    return {
      records: [...records.values()],
      uncertain: uncertain.records,
      retryTimestamp,
      recovery: this.recovery,
    };
  }

  appendPut(
    record: AdmissionRecord,
    retryTimestamp: RetryTimestamp,
  ): Promise<void> {
    return this.serialize(() =>
      this.appendEntry({ v: 1, t: retryTimestamp, put: record }),
    );
  }

  appendDrop(
    requestIds: readonly string[],
    retryTimestamp: RetryTimestamp,
  ): Promise<void> {
    if (requestIds.length === 0) {
      return Promise.resolve();
    }
    return this.serialize(() =>
      this.appendEntry({ v: 1, t: retryTimestamp, drop: requestIds }),
    );
  }

  writeUncertain(record: AdmissionRecord): Promise<void> {
    return this.serialize(() => this.writeUncertainInternal(record));
  }

  private async writeUncertainInternal(record: AdmissionRecord): Promise<void> {
    if (this.closed) {
      throw new JournalError('closed', 'journal is closed');
    }
    this.assertOwned();
    const body = JSON.stringify({
      v: 1,
      record,
      checksum: sha256(JSON.stringify(record)),
    } satisfies UncertainEvidence);
    const target = join(this.directory, uncertainMarkerName(record.requestId));
    const temporary = `${target}.tmp-${process.pid}-${randomBytes(6).toString('hex')}`;
    const handle = await fsPromises.open(temporary, 'wx', 0o600);
    try {
      await handle.writeFile(body, 'utf8');
      await handle.sync();
    } finally {
      await handle.close();
    }
    try {
      await fsPromises.rename(temporary, target);
    } catch (error) {
      await fsPromises.unlink(temporary).catch(() => undefined);
      throw error;
    }
  }

  clearUncertain(requestId: string): Promise<void> {
    return this.serialize(() => this.clearUncertainInternal(requestId));
  }

  private async clearUncertainInternal(requestId: string): Promise<void> {
    if (this.closed) {
      throw new JournalError('closed', 'journal is closed');
    }
    this.assertOwned();
    const target = join(this.directory, uncertainMarkerName(requestId));
    try {
      await fsPromises.unlink(target);
    } catch (error) {
      if ((error as NodeJS.ErrnoException).code !== 'ENOENT') {
        throw error;
      }
    }
  }

  shouldCompact(): boolean {
    // A large retained snapshot is not new append traffic. Otherwise a live
    // snapshot above the threshold rewrites itself after every transition.
    return this.bytes - this.compactedBytes >= this.compactAtBytes;
  }

  compact(
    records: readonly AdmissionRecord[],
    retryTimestamp: RetryTimestamp,
    reservedBytes = 0,
  ): Promise<void> {
    return this.serialize(() =>
      this.compactInternal(records, retryTimestamp, reservedBytes),
    );
  }

  private async compactInternal(
    records: readonly AdmissionRecord[],
    retryTimestamp: RetryTimestamp,
    reservedBytes: number,
  ): Promise<void> {
    if (this.closed) {
      throw new JournalError('closed', 'journal is closed');
    }
    // Compaction replaces the journal wholesale, so it is itself a write:
    // refuse while restoration of a failed append is unproven, before the
    // descriptor closes or any replacement exists.
    if (this.writesPoisoned) {
      throw new JournalError(
        'writes-poisoned',
        'journal writes are poisoned because a failed append could not be restored to the last proven length',
        { bytes: this.bytes },
      );
    }
    this.assertOwned();
    await this.closeAppendHandle();
    const temporaryPath = `${this.journalPath}.tmp-${process.pid}-${randomBytes(6).toString('hex')}`;
    try {
      const handle = await fsPromises.open(temporaryPath, 'wx', 0o600);
      let bytes = 0;
      try {
        const entries: JournalEntry[] = [
          { v: 1, t: retryTimestamp, retry: retryTimestamp },
          ...records.map((record) => ({
            v: 1 as const,
            t: retryTimestamp,
            put: record,
          })),
        ];
        for (let index = 0; index < entries.length; index += 1) {
          const frame = encodeFrame(entries[index], this.maxFrameBytes);
          if (frame.length > this.maxJournalBytes - reservedBytes - bytes) {
            throw new JournalError(
              'journal-too-large',
              'compacted journal cannot preserve lifecycle reservations',
              { bytes, reservedBytes, maxJournalBytes: this.maxJournalBytes },
            );
          }
          await writeFully(handle, frame, bytes);
          bytes += frame.length;
          if ((index & 63) === 63) {
            await new Promise<void>((resolve) => setImmediate(resolve));
          }
        }
        await handle.sync();
      } finally {
        await handle.close();
      }
      if (bytes > this.maxJournalBytes - reservedBytes) {
        throw new JournalError(
          'journal-too-large',
          'compacted journal would exceed the configured byte bound',
          { bytes, reservedBytes, maxJournalBytes: this.maxJournalBytes },
        );
      }
      await fsPromises.rename(temporaryPath, this.journalPath);
      this.bytes = bytes;
      this.compactedBytes = bytes;
      await this.syncDirectory();
    } catch (error) {
      await fsPromises.unlink(temporaryPath).catch(() => undefined);
      throw new JournalError(
        'compact-failed',
        'journal compaction failed; the previous journal remains authoritative',
        {},
        { cause: error },
      );
    }
  }

  get fileBytes(): number {
    return this.bytes;
  }

  get journalLimit(): number {
    return this.maxJournalBytes;
  }

  measurePut(record: AdmissionRecord, retryTimestamp: RetryTimestamp): number {
    return encodeFrame(
      { v: 1, t: retryTimestamp, put: record },
      this.maxFrameBytes,
    ).length;
  }

  get maximumFrameBytes(): number {
    return this.maxFrameBytes + 8;
  }

  async close(): Promise<void> {
    if (this.closed) {
      return;
    }
    this.closed = true;
    while (this.pendingWrites.size > 0) {
      await Promise.allSettled([...this.pendingWrites]);
    }
    await this.closeAppendHandle();
    await this.releaseLock();
  }

  private async appendEntry(entry: JournalEntry): Promise<void> {
    if (this.closed) {
      throw new JournalError('closed', 'journal is closed');
    }
    this.assertOwned();
    const frame = encodeFrame(entry, this.maxFrameBytes);
    if (this.bytes + frame.length > this.maxJournalBytes) {
      throw new JournalError(
        'journal-too-large',
        'journal append would exceed the configured byte bound',
        {
          bytes: this.bytes,
          frameBytes: frame.length,
          maxJournalBytes: this.maxJournalBytes,
        },
      );
    }
    if (this.writesPoisoned) {
      throw new JournalError(
        'writes-poisoned',
        'journal writes are poisoned because a failed append could not be restored to the last proven length',
        { bytes: this.bytes },
      );
    }
    try {
      const handle = await this.handle();
      try {
        await writeFully(handle, frame, this.bytes);
        await this.beforeSync?.();
        await handle.sync();
      } catch (error) {
        // The append did not reach a known durable commit, and the physical
        // tail may hold a partial or complete copy of the frame. Restore the
        // last proven length through this same verified handle and prove the
        // restoration durable before any later append may be attempted. This
        // rollback is inside the journal serialization, so no other writer
        // can interleave with it.
        try {
          await handle.truncate(this.bytes);
          await handle.sync();
        } catch {
          this.writesPoisoned = true;
        }
        if (error instanceof JournalError) {
          throw error;
        }
        throw new JournalError(
          'sync-failed',
          'journal append did not reach a known durable commit',
          {},
          { cause: error },
        );
      }
    } catch (error) {
      if (error instanceof JournalError) {
        throw error;
      }
      throw new JournalError(
        'sync-failed',
        'journal append did not reach a known durable commit',
        {},
        { cause: error },
      );
    }
    this.bytes += frame.length;
  }

  private async handle(): Promise<FileHandle> {
    if (this.appendHandle === null) {
      const noFollow = fsConstants.O_NOFOLLOW ?? 0;
      const handle = await fsPromises.open(
        this.journalPath,
        fsConstants.O_WRONLY |
          fsConstants.O_CREAT |
          (process.platform === 'win32' ? 0 : noFollow),
        0o600,
      );
      try {
        const opened = await handle.stat();
        verifyJournalFileIdentity(this.journalPath, opened);
      } catch (error) {
        await handle.close().catch(() => undefined);
        throw error;
      }
      this.appendHandle = handle;
    }
    return this.appendHandle;
  }

  private async closeAppendHandle(): Promise<void> {
    if (this.appendHandle !== null) {
      const handle = this.appendHandle;
      this.appendHandle = null;
      await handle.close().catch(() => undefined);
    }
  }

  private async syncDirectory(): Promise<void> {
    try {
      const handle = await fsPromises.open(this.directory, 'r');
      try {
        await handle.sync();
      } finally {
        await handle.close();
      }
    } catch {
      this.recovery = {
        ...this.recovery,
        directorySyncSupported: false,
      };
    }
  }

  private quarantineTail(tail: Buffer): string {
    const name = `${JOURNAL_FILE_NAME}.torn-${this.now()}-${randomBytes(6).toString('hex')}`;
    const path = join(this.directory, name);
    try {
      const fd = openSync(path, 'wx', 0o600);
      try {
        let written = 0;
        while (written < tail.length) {
          const count = writeSync(fd, tail, written, tail.length - written);
          if (count <= 0) {
            throw new Error('quarantine write made no progress');
          }
          written += count;
        }
        fsyncSync(fd);
      } finally {
        closeSync(fd);
      }
    } catch (error) {
      throw new JournalError(
        'corrupt-journal',
        'torn journal tail could not be preserved, so startup stopped',
        { quarantineFile: name },
        { cause: error },
      );
    }
    return name;
  }

  private loadUncertain(records: Map<string, AdmissionRecord>): {
    records: AdmissionRecord[];
    discarded: number;
  } {
    const found: AdmissionRecord[] = [];
    let discarded = 0;
    const names = readdirSync(this.directory).filter((name) =>
      name.startsWith(UNCERTAIN_PREFIX),
    );
    if (names.length > MAX_UNCERTAIN_MARKERS) {
      throw new JournalError(
        'journal-too-large',
        'uncertainty marker count exceeds the configured bound',
        { markers: names.length, maxMarkers: MAX_UNCERTAIN_MARKERS },
      );
    }
    for (const name of names) {
      if (name.includes('.tmp-')) {
        try {
          unlinkSync(join(this.directory, name));
        } catch {
          // A leftover temporary marker is harmless.
        }
        continue;
      }
      if (!name.endsWith(UNCERTAIN_SUFFIX)) {
        continue;
      }
      const path = join(this.directory, name);
      let parsed: unknown;
      try {
        parsed = JSON.parse(readFileSync(path, 'utf8')) as unknown;
      } catch (error) {
        throw new JournalError(
          'corrupt-journal',
          'uncertainty marker is not valid JSON',
          { marker: name },
          { cause: error },
        );
      }
      const marker = parsed as unknown as Partial<UncertainEvidence>;
      if (
        !isPlainObject(parsed) ||
        marker.v !== 1 ||
        !isAdmissionRecord(marker.record) ||
        marker.checksum !== sha256(JSON.stringify(marker.record))
      ) {
        throw new JournalError(
          'corrupt-journal',
          'uncertainty marker is invalid',
          { marker: name },
        );
      }
      const record = marker.record as AdmissionRecord;
      if (record.reservationsReleased) {
        try {
          unlinkSync(path);
          discarded += 1;
        } catch {
          // A released marker is redundant; the journal owns the record.
        }
        continue;
      }
      if (records.has(record.requestId)) {
        try {
          unlinkSync(path);
          discarded += 1;
        } catch {
          // The journal record is authoritative even if cleanup failed.
        }
        continue;
      }
      found.push(record);
    }
    return { records: found, discarded };
  }

  private lockRefusal(
    reason: LockReason,
    detail: Readonly<Record<string, unknown>>,
  ): JournalError {
    return new JournalError(
      'installation-locked',
      'another live or ambiguous process owns this installation journal',
      { reason, ...detail },
    );
  }

  private installationIdentityHash(): string {
    return sha256(this.lockIdentity).slice(0, 32);
  }

  private inProcessReason(
    identityHash: string,
    port: number,
  ): LockReason | null {
    const active = JournalStore.activePorts.get(port);
    if (active === undefined || active.identityHash !== identityHash) {
      return null;
    }
    return active.state === 'open'
      ? 'in-process-owner'
      : 'release-not-complete';
  }

  /**
   * One concurrent sweep of every candidate over a single probe socket: about
   * one probe budget total, not one round trip per candidate. A silent
   * candidate is not ownership; the caller may bind a free port, but never
   * claims an answered one.
   */
  private sweepOwners(
    ports: readonly number[],
    identityHash: string,
    skipIndex: number | null = null,
  ): Promise<readonly LockSweepResult[]> {
    const targets: Array<{ readonly index: number; readonly port: number }> =
      [];
    const results: Array<LockSweepResult | null> = ports.map((port, index) => {
      if (index === skipIndex) return { index, owner: null };
      const active = JournalStore.activePorts.get(port);
      if (active !== undefined && active.identityHash === identityHash) {
        // Exact in-process truth needs no round trip.
        return {
          index,
          owner: { identityHash, instanceId: 'in-process', openedAt: 0 },
        };
      }
      targets.push({ index, port });
      return null;
    });
    if (targets.length === 0) {
      return Promise.resolve(results as LockSweepResult[]);
    }
    return new Promise((resolve) => {
      const socket = createSocket('udp4');
      const answers = new Map<number, LockOwnerAnswer>();
      const timers: NodeJS.Timeout[] = [];
      let settled = false;
      const finish = (): void => {
        if (settled) return;
        settled = true;
        for (const timer of timers) clearTimeout(timer);
        try {
          socket.close();
        } catch {
          // The probe socket owns no further resources.
        }
        resolve(
          results.map(
            (result, index) =>
              result ?? { index, owner: answers.get(ports[index]!) ?? null },
          ),
        );
      };
      socket.on('message', (message, remote) => {
        if (remote.address !== '127.0.0.1' && remote.address !== '::1') return;
        const text = message.toString('utf8');
        if (!text.startsWith(LOCK_OWNER_PREFIX)) return;
        const [hash, instanceId, openedAt] = text
          .slice(LOCK_OWNER_PREFIX.length)
          .split(' ');
        if (hash === undefined || instanceId === undefined) return;
        const claimedAt = Number(openedAt);
        answers.set(remote.port, {
          identityHash: hash,
          instanceId,
          openedAt: Number.isSafeInteger(claimedAt) ? claimedAt : 0,
        });
        if (answers.size === targets.length) finish();
      });
      socket.once('error', finish);
      const sendAll = (): void => {
        for (const target of targets) {
          if (answers.has(target.port)) continue;
          try {
            socket.send(LOCK_PROBE_WIRE, target.port, '127.0.0.1');
          } catch {
            // A refused send leaves that candidate unverified.
          }
        }
      };
      socket.bind(0, '127.0.0.1', () => {
        sendAll();
        const retransmit = setTimeout(sendAll, Math.floor(LOCK_PROBE_MS / 2));
        const expiry = setTimeout(finish, LOCK_PROBE_MS);
        retransmit.unref();
        expiry.unref();
        timers.push(retransmit, expiry);
      });
    });
  }

  /**
   * Total order over live claims: mint time, then instance id. Both sides of a
   * race compare the same values, so exactly one keeps the installation.
   */
  private claimPrecedes(
    other: LockOwnerAnswer,
    openedAt: number,
    instanceId: string,
  ): boolean {
    if (other.openedAt !== openedAt) return other.openedAt < openedAt;
    return other.instanceId < instanceId;
  }

  private conflictReason(
    sweep: readonly LockSweepResult[],
    ports: readonly number[],
    identityHash: string,
  ): {
    readonly reason: LockReason;
    readonly index: number;
    readonly port: number;
  } {
    const conflict = sweep.find(
      (result) =>
        result.owner !== null && result.owner.identityHash === identityHash,
    );
    const index = conflict?.index ?? 0;
    return {
      reason:
        this.inProcessReason(identityHash, ports[index]!) ?? 'owner-elsewhere',
      index,
      port: ports[index]!,
    };
  }

  private bindLockSocket(
    port: number,
    identityHash: string,
    instanceId: string,
    openedAt: number,
  ): Promise<Socket | null> {
    return new Promise((resolve) => {
      const socket = createSocket('udp4');
      const refuse = (): void => {
        try {
          socket.close();
        } catch {
          // The failed socket owns no further resources.
        }
        resolve(null);
      };
      socket.once('error', refuse);
      socket.bind({ port, address: '127.0.0.1', exclusive: true }, () => {
        socket.off('error', refuse);
        socket.on('message', (message, remote) => {
          if (remote.address !== '127.0.0.1' && remote.address !== '::1')
            return;
          if (message.length > LOCK_PROBE_WIRE.length) return;
          if (message.toString('utf8') !== LOCK_PROBE_WIRE) return;
          try {
            socket.send(
              `${LOCK_OWNER_PREFIX}${identityHash} ${instanceId} ${openedAt}`,
              remote.port,
              '127.0.0.1',
            );
          } catch {
            // A closed owner cannot answer; the probe stays unverified.
          }
        });
        socket.on('error', () => {
          if (!this.closed) {
            this.lockLost = true;
          }
        });
        resolve(socket);
      });
    });
  }

  private async acquireLock(): Promise<void> {
    const identityHash = this.installationIdentityHash();
    const ports = deriveLockPorts(this.lockIdentity);
    // The claim is minted before any wait, so a longer sweep never makes this
    // process look newer than a competitor that started later but bound first.
    const openedAt = this.now();
    const instanceId = randomBytes(16).toString('hex');
    for (const port of ports) {
      const reason = this.inProcessReason(identityHash, port);
      if (reason !== null) {
        throw this.lockRefusal(reason, { port, identityHash });
      }
    }
    // An owner may sit on any candidate. Every newcomer proves there is no
    // same-identity owner anywhere in the range before binding anything, so a
    // freed lower candidate can never be stolen from a live owner.
    const sweep = await this.sweepOwners(ports, identityHash);
    if (
      sweep.some(
        (result) =>
          result.owner !== null && result.owner.identityHash === identityHash,
      )
    ) {
      const conflict = this.conflictReason(sweep, ports, identityHash);
      throw this.lockRefusal(conflict.reason, {
        port: conflict.port,
        index: conflict.index,
        identityHash,
      });
    }
    await this.beforeLockBind?.();
    let index = -1;
    let socket: Socket | null = null;
    for (const [candidate, port] of ports.entries()) {
      const bound = await this.bindLockSocket(
        port,
        identityHash,
        instanceId,
        openedAt,
      );
      if (bound !== null) {
        index = candidate;
        socket = bound;
        break;
      }
    }
    if (socket === null) {
      const answered = sweep.some((result) => result.owner !== null);
      throw this.lockRefusal(
        answered ? 'foreign-occupant' : 'unverified-occupant',
        { identityHash, candidates: ports.length },
      );
    }
    const port = ports[index]!;
    // Simultaneous openers can both bind before either is visible, and a
    // competitor that bound first may already have committed before this bind
    // -- candidate index alone cannot order them. The oldest claim wins, and
    // the claim carries its mint time plus a unique instance id, so both sides
    // reach the same verdict without either needing to watch the other.
    const resweep = await this.sweepOwners(ports, identityHash, index);
    const older = resweep.find(
      (result) =>
        result.owner !== null &&
        result.owner.identityHash === identityHash &&
        this.claimPrecedes(result.owner, openedAt, instanceId),
    );
    if (older !== undefined) {
      try {
        socket.close();
      } catch {
        // The losing socket owns no further resources.
      }
      throw this.lockRefusal(
        this.inProcessReason(identityHash, ports[older.index]!) ??
          'owner-elsewhere',
        { port: ports[older.index]!, index: older.index, identityHash },
      );
    }
    socket.unref();
    JournalStore.activePorts.set(port, { state: 'open', identityHash });
    this.lockSocket = socket;
    this.lockPortNumber = port;
    this.lockInstance = instanceId;
    try {
      writeFileSync(
        this.lockPath,
        JSON.stringify({
          pid: process.pid,
          instanceId,
          endpoint: 'udp',
          port,
          identityHash,
          openedAt,
        }),
        { mode: 0o600 },
      );
    } catch (error) {
      await this.releaseLock();
      throw error;
    }
  }

  private assertOwned(): void {
    if (this.lockLost) {
      throw new JournalError(
        'installation-locked',
        'journal ownership was lost by the process-lifetime lock',
      );
    }
  }

  /** Orders every file mutation after the previous one; failures do not stop the queue. */
  private serialize<T>(operation: () => Promise<T>): Promise<T> {
    const run = this.tail.then(operation, operation);
    this.tail = run.then(
      () => undefined,
      () => undefined,
    );
    return this.track(run);
  }

  private track<T>(promise: Promise<T>): Promise<T> {
    this.pendingWrites.add(promise);
    void promise
      .finally(() => this.pendingWrites.delete(promise))
      .catch(() => undefined);
    return promise;
  }

  private async releaseLock(): Promise<void> {
    const socket = this.lockSocket;
    const port = this.lockPortNumber;
    this.lockSocket = null;
    if (port !== null) {
      JournalStore.activePorts.set(port, {
        state: 'closing',
        identityHash: this.installationIdentityHash(),
      });
    }
    this.removeLockMetadata();
    if (socket !== null) {
      await new Promise<void>((resolve) => {
        try {
          socket.close(() => resolve());
        } catch {
          resolve();
        }
      });
    }
    if (port !== null) {
      JournalStore.activePorts.delete(port);
      this.lockPortNumber = null;
    }
  }

  private removeLockMetadata(): void {
    const instance = this.lockInstance;
    this.lockInstance = null;
    if (instance === null) {
      return;
    }
    try {
      const parsed = JSON.parse(readFileSync(this.lockPath, 'utf8')) as {
        instanceId?: unknown;
      };
      if (parsed.instanceId === instance) {
        unlinkSync(this.lockPath);
      }
    } catch {
      // Missing or replaced metadata is advisory only.
    }
  }

  private removeTempFiles(): number {
    let removed = 0;
    for (const name of readdirSync(this.directory)) {
      const journalTemp = name.startsWith(`${JOURNAL_FILE_NAME}.tmp-`);
      const markerTemp =
        name.startsWith(UNCERTAIN_PREFIX) && name.includes('.tmp-');
      if (!journalTemp && !markerTemp) {
        continue;
      }
      try {
        unlinkSync(join(this.directory, name));
        removed += 1;
      } catch {
        // A leftover temporary file is harmless; report nothing removed.
      }
    }
    return removed;
  }
}

async function writeFully(
  handle: FileHandle,
  frame: Buffer,
  position: number,
): Promise<void> {
  let written = 0;
  while (written < frame.length) {
    const { bytesWritten } = await handle.write(
      frame,
      written,
      frame.length - written,
      position + written,
    );
    if (bytesWritten <= 0) {
      throw new JournalError('write-failed', 'journal write made no progress', {
        written,
        expected: frame.length,
      });
    }
    written += bytesWritten;
  }
}
