/**
 * @license
 * SPDX-License-Identifier: Apache-2.0
 */

/**
 * Optional observed-batch timing index.
 *
 * A record is one fixed 32-byte sample taken when a batch is observed, never
 * per line and never after a delayed write. With the feature off nothing is
 * allocated or indexed. The index stops permanently at its bound, keeps the
 * indexed prefix, and reports `budget-exhausted` rather than inventing times.
 */

import { open as openFile } from 'node:fs/promises';
import type { FileHandle } from 'node:fs/promises';

import type {
  LineTimestampMode,
  TimingCoverage,
  TimingIndexStatus,
  TimingUnavailableReason,
} from '../types.js';

export const TIMING_RECORD_BYTES = 32;

export interface TimingSampleRecord {
  readonly startOffset: number;
  readonly endOffset: number;
  readonly utcMilliseconds: number;
  readonly utcOffsetMinutes: number;
}

export interface TimingIndexHost {
  /** Reserve `bytes` of resident timing memory; false when the bound refuses. */
  chargeResident(bytes: number): boolean;
  releaseResident(bytes: number): void;
  /** Reserve `bytes` of durable sidecar quota; false when quota refuses. */
  chargeSidecar(bytes: number): boolean;
  releaseSidecar(bytes: number): void;
}

export interface TimingIndexOptions {
  readonly mode: LineTimestampMode;
  /** Null keeps the index resident only (preview-only output). */
  readonly filePath: string | null;
  readonly capacityBytes: number;
  readonly host: TimingIndexHost;
  readonly clock: () => { utcMilliseconds: number; utcOffsetMinutes: number };
}

function encodeRecord(
  sample: TimingSampleRecord,
  recordBytes = TIMING_RECORD_BYTES,
): Buffer {
  const buffer = Buffer.alloc(recordBytes);
  buffer.writeBigUInt64BE(BigInt(sample.startOffset), 0);
  buffer.writeBigUInt64BE(BigInt(sample.endOffset), 8);
  buffer.writeBigUInt64BE(BigInt(sample.utcMilliseconds), 16);
  buffer.writeInt16BE(sample.utcOffsetMinutes, 24);
  buffer.writeUInt16BE(0, 26);
  buffer.fill(0, 28, TIMING_RECORD_BYTES);
  return buffer;
}

function decodeRecord(buffer: Buffer, offset = 0): TimingSampleRecord {
  return {
    startOffset: Number(buffer.readBigUInt64BE(offset)),
    endOffset: Number(buffer.readBigUInt64BE(offset + 8)),
    utcMilliseconds: Number(buffer.readBigUInt64BE(offset + 16)),
    utcOffsetMinutes: buffer.readInt16BE(offset + 24),
  };
}

/** Synchronous lookup over one bounded window of records. */
export class TimingWindow {
  constructor(private readonly records: readonly TimingSampleRecord[]) {}

  at(offset: number): {
    utcMilliseconds: number;
    utcOffsetMinutes: number;
  } | null {
    let low = 0;
    let high = this.records.length - 1;
    while (low <= high) {
      const middle = (low + high) >> 1;
      const record = this.records[middle] as TimingSampleRecord;
      if (offset < record.startOffset) {
        high = middle - 1;
      } else if (offset >= record.endOffset) {
        low = middle + 1;
      } else {
        return {
          utcMilliseconds: record.utcMilliseconds,
          utcOffsetMinutes: record.utcOffsetMinutes,
        };
      }
    }
    return null;
  }
}

export class TimingIndex {
  private handle: FileHandle | null = null;
  private resident: Buffer | null = null;
  private residentBytes = 0;
  private sidecarBytes = 0;
  private count = 0;
  private lastEnd: number | null = null;
  private stoppedReason: TimingUnavailableReason | null = null;
  private readonly enabled: boolean;

  private constructor(private readonly options: TimingIndexOptions) {
    this.enabled = options.mode === 'observed';
  }

  static async open(options: TimingIndexOptions): Promise<TimingIndex> {
    const index = new TimingIndex(options);
    if (!index.enabled) {
      return index;
    }
    if (options.filePath === null) {
      index.resident = Buffer.alloc(0);
      return index;
    }
    index.handle = await openFile(options.filePath, 'w+');
    return index;
  }

  /** Open an existing sidecar for replay without truncating it. */
  static async openExisting(
    filePath: string,
    recordBytes: number,
    capacityBytes: number,
    retainClose: (close: () => Promise<void>) => void,
  ): Promise<TimingIndex> {
    const index = new TimingIndex({
      mode: 'observed',
      filePath,
      capacityBytes,
      host: {
        chargeResident: () => true,
        releaseResident: () => undefined,
        chargeSidecar: () => true,
        releaseSidecar: () => undefined,
      },
      clock: () => ({ utcMilliseconds: 0, utcOffsetMinutes: 0 }),
    });
    try {
      index.handle = await openFile(filePath, 'r+');
      const info = await index.handle.stat();
      if (
        !info.isFile() ||
        recordBytes !== TIMING_RECORD_BYTES ||
        info.size % recordBytes !== 0
      )
        throw new Error('Malformed timing sidecar size.');
      index.count = Math.floor(info.size / recordBytes);
      index.sidecarBytes = index.count * recordBytes;
      index.resident = null;
      const last =
        index.count === 0 ? null : await index.readRecord(index.count - 1);
      if (index.count > 0 && last === null)
        throw new Error('Truncated timing sidecar.');
      index.lastEnd = last === null ? null : last.endOffset;
      return index;
    } catch (error) {
      if (index.handle !== null) {
        try {
          await index.close();
        } catch {
          retainClose(() => index.close());
        }
      }
      throw error;
    }
  }

  get mode(): LineTimestampMode {
    return this.options.mode;
  }

  get indexedThrough(): number | null {
    return this.lastEnd;
  }

  get retainedRecords(): number {
    return this.count;
  }

  get residentUsage(): number {
    return this.residentBytes;
  }

  /** Bytes charged to quota for the durable sidecar (zero for memory indexes). */
  get sidecarBytesWritten(): number {
    return this.options.filePath === null ? 0 : this.sidecarBytes;
  }

  get stopped(): boolean {
    return this.stoppedReason !== null;
  }

  private get capacityReached(): boolean {
    return this.sidecarBytes + TIMING_RECORD_BYTES > this.options.capacityBytes;
  }

  /** Sample the observation clock once for a newly observed batch. */
  sample(): { utcMilliseconds: number; utcOffsetMinutes: number } {
    return this.options.clock();
  }

  async append(sample: TimingSampleRecord): Promise<boolean> {
    if (!this.enabled || this.stoppedReason !== null) {
      return false;
    }
    if (this.capacityReached) {
      this.stoppedReason = 'budget-exhausted';
      return false;
    }
    if (this.handle === null) {
      if (!this.options.host.chargeResident(TIMING_RECORD_BYTES)) {
        this.stoppedReason = 'budget-exhausted';
        return false;
      }
      this.residentBytes += TIMING_RECORD_BYTES;
      const next = Buffer.alloc(this.residentBytes);
      this.resident?.copy(next, 0);
      this.resident = next;
    } else if (!this.options.host.chargeSidecar(TIMING_RECORD_BYTES)) {
      this.stoppedReason = 'budget-exhausted';
      return false;
    }

    const record = encodeRecord(sample);
    if (this.handle === null) {
      (this.resident as Buffer).set(record, this.sidecarBytes);
    } else {
      await this.handle.write(record, 0, record.length, this.sidecarBytes);
    }
    this.sidecarBytes += record.length;
    this.count += 1;
    this.lastEnd = sample.endOffset;
    return true;
  }

  /** Read the records covering [start, end) only; bounded by the page budget. */
  async window(start: number, end: number): Promise<TimingWindow> {
    if (!this.enabled || this.count === 0 || end <= start) {
      return new TimingWindow([]);
    }
    const first = await this.findIndex(start);
    const records: TimingSampleRecord[] = [];
    for (let index = first; index < this.count; index += 1) {
      const record = await this.readRecord(index);
      if (record === null) {
        break;
      }
      if (record.startOffset >= end) {
        break;
      }
      records.push(record);
    }
    return new TimingWindow(records);
  }

  private async findIndex(offset: number): Promise<number> {
    let low = 0;
    let high = this.count - 1;
    let found = this.count;
    while (low <= high) {
      const middle = (low + high) >> 1;
      const record = await this.readRecord(middle);
      if (record === null) {
        return this.count;
      }
      if (record.endOffset > offset) {
        found = middle;
        high = middle - 1;
      } else {
        low = middle + 1;
      }
    }
    return found;
  }

  private async readRecord(index: number): Promise<TimingSampleRecord | null> {
    if (index < 0 || index >= this.count) {
      return null;
    }
    const start = index * TIMING_RECORD_BYTES;
    if (this.handle === null) {
      return this.resident === null ? null : decodeRecord(this.resident, start);
    }
    const buffer = Buffer.alloc(TIMING_RECORD_BYTES);
    const { bytesRead } = await this.handle.read(
      buffer,
      0,
      TIMING_RECORD_BYTES,
      start,
    );
    return bytesRead === TIMING_RECORD_BYTES ? decodeRecord(buffer) : null;
  }

  coverage(
    finalOffset: number | null,
    producerEnded: boolean,
    override: TimingUnavailableReason | null = null,
  ): TimingCoverage {
    if (!this.enabled) {
      return {
        state: 'unavailable',
        reason: 'disabled',
        indexedThrough: null,
        retainedRecords: 0,
        retainedBytes: 0,
        residentBytes: 0,
      };
    }
    if (override !== null) {
      return {
        state: 'unavailable',
        reason: override,
        indexedThrough: this.lastEnd,
        retainedRecords: this.count,
        retainedBytes: this.count * TIMING_RECORD_BYTES,
        residentBytes: this.residentBytes,
      };
    }
    const complete =
      producerEnded &&
      finalOffset !== null &&
      this.lastEnd !== null &&
      this.lastEnd === finalOffset &&
      this.stoppedReason === null;
    const partial = this.count > 0;
    return {
      state: complete ? 'complete' : partial ? 'partial' : 'unavailable',
      reason:
        this.stoppedReason ?? (partial || complete ? null : 'not-captured'),
      indexedThrough: this.lastEnd,
      retainedRecords: this.count,
      retainedBytes: this.count * TIMING_RECORD_BYTES,
      residentBytes: this.residentBytes,
    };
  }

  status(
    finalOffset: number | null,
    producerEnded: boolean,
    override: TimingUnavailableReason | null = null,
  ): TimingIndexStatus {
    const coverage = this.coverage(finalOffset, producerEnded, override);
    return {
      mode: this.options.mode,
      indexing: this.enabled && this.stoppedReason === null,
      coverage: coverage.state,
      reason: coverage.reason,
      indexedThrough: this.lastEnd,
    };
  }

  async finalize(onSyncFailure?: (error: unknown) => void): Promise<void> {
    if (this.handle !== null) {
      await this.handle.sync().catch((error: unknown) => {
        try {
          onSyncFailure?.(error);
        } catch {
          /* Observation never changes finalization. */
        }
      });
    }
  }

  /**
   * Move the durable records into the resident buffer and close the file. A
   * capture that keeps no artifact still serves its samples after the terminal
   * transition, and the caller keeps the ledger charge until disposal.
   */
  async retainRecords(): Promise<void> {
    if (this.handle === null) return;
    if (this.count === 0) {
      await this.handle.close();
      this.handle = null;
      return;
    }
    const buffer = Buffer.alloc(this.count * TIMING_RECORD_BYTES);
    const { bytesRead } = await this.handle.read(buffer, 0, buffer.length, 0);
    await this.handle.close();
    this.handle = null;
    this.resident = buffer.subarray(0, bytesRead);
    this.residentBytes = bytesRead;
    this.sidecarBytes = 0;
  }

  async close(options: { releaseSidecar?: boolean } = {}): Promise<void> {
    if (this.handle !== null) {
      await this.handle.close();
      this.handle = null;
    }
    if (options.releaseSidecar === false) {
      this.releaseResidentCharges();
      return;
    }
    this.releaseCharges();
  }

  private releaseResidentCharges(): void {
    if (this.residentBytes > 0) {
      this.options.host.releaseResident(this.residentBytes);
      this.residentBytes = 0;
    }
    this.sidecarBytes = 0;
  }

  private releaseCharges(): void {
    if (this.residentBytes > 0) {
      this.options.host.releaseResident(this.residentBytes);
      this.residentBytes = 0;
    }
    if (this.sidecarBytes > 0) {
      this.options.host.releaseSidecar(this.sidecarBytes);
      this.sidecarBytes = 0;
    }
  }
}
