/**
 * @license
 * SPDX-License-Identifier: Apache-2.0
 */

/**
 * Managed artifact data file lifecycle.
 *
 * Quota is reserved atomically before each write, data lands in a `.partial`
 * file from offset zero, the open handle is flushed and closed before the rename
 * to its final name, and only verified managed deletion returns the charge.
 */

import { open as openFile, rename } from 'node:fs/promises';
import type { FileHandle } from 'node:fs/promises';

import type { OperationError } from '../types.js';
import type { ArtifactQuota, QuotaReservation } from '../artifacts/quota.js';
import { removeManagedFile } from '../artifacts/paths.js';
import type { ManagedRoot } from '../artifacts/paths.js';

export interface ArtifactStorageOptions {
  /** Verified artifact directory; deletion never follows a swapped link. */
  readonly root: ManagedRoot;
  readonly partialPath: string;
  readonly finalPath: string;
  readonly quota: ArtifactQuota;
  readonly requestId: string;
  /**
   * Development fault probe: returns an OS error to apply instead of the real
   * write. The production factory passes none, and no MCP input can reach it.
   */
  readonly writeFault?: () => NodeJS.ErrnoException | null;
}

export type StorageWrite =
  | { ok: true; bytesWritten: number }
  | { ok: false; error: OperationError; bytesWritten: number };

function diskError(
  error: unknown,
  partialPath: string,
  retained: number,
): OperationError {
  const code = (error as NodeJS.ErrnoException).code;
  if (code === 'ENOSPC') {
    return {
      code: 'DISK_FULL',
      phase: 'running',
      message: 'the artifact volume is full; the partial prefix is retained',
      retryable: false,
      scope: partialPath,
      partialOutput: { retainedBytes: retained },
    };
  }
  if (code === 'EACCES' || code === 'EPERM') {
    return {
      code: 'FILE_PERMISSION',
      phase: 'artifact',
      message: 'the artifact directory cannot be written by this process',
      retryable: false,
      scope: partialPath,
      partialOutput: { retainedBytes: retained },
    };
  }
  return {
    code: 'INTERNAL',
    phase: 'artifact',
    message: error instanceof Error ? error.message : 'artifact write failed',
    retryable: false,
    certainty: 'uncertain',
    partialOutput: { retainedBytes: retained },
  };
}

export class ArtifactStorage {
  private handle: FileHandle | null = null;
  private position = 0;
  private readonly reservations: QuotaReservation[] = [];
  private committed = false;

  private constructor(private readonly options: ArtifactStorageOptions) {}

  static async create(
    options: ArtifactStorageOptions,
  ): Promise<ArtifactStorage> {
    const storage = new ArtifactStorage(options);
    storage.handle = await openFile(options.partialPath, 'wx');
    return storage;
  }

  get bytesWritten(): number {
    return this.position;
  }

  get isCommitted(): boolean {
    return this.committed;
  }

  /** Exact bytes reserved for this data file; quota returns only on deletion. */
  get reservedBytes(): number {
    let total = 0;
    for (const reservation of this.reservations) {
      total += reservation.bytes;
    }
    return total;
  }

  async write(bytes: Uint8Array): Promise<StorageWrite> {
    if (this.handle === null || this.committed) {
      return {
        ok: false,
        bytesWritten: this.position,
        error: {
          code: 'ENDPOINT_CLOSED',
          phase: 'write',
          message: 'the managed capture is not writable',
          retryable: false,
        },
      };
    }
    const reservation = this.options.quota.reserve(
      bytes.byteLength,
      this.options.requestId,
    );
    if (!reservation.ok) {
      return {
        ok: false,
        bytesWritten: this.position,
        error: reservation.error,
      };
    }
    this.reservations.push(reservation.reservation);
    const fault = this.options.writeFault?.() ?? null;
    if (fault !== null) {
      // The reservation and the partial prefix stay charged: nothing was
      // renamed and no success record can be finalized from this capture.
      return {
        ok: false,
        bytesWritten: this.position,
        error: diskError(fault, this.options.partialPath, this.position),
      };
    }
    try {
      const { bytesWritten } = await this.handle.write(
        bytes,
        0,
        bytes.byteLength,
        this.position,
      );
      this.position += bytesWritten;
      if (bytesWritten !== bytes.byteLength) {
        return {
          ok: false,
          bytesWritten: this.position,
          error: diskError(
            new Error('the artifact file accepted a partial write'),
            this.options.partialPath,
            this.position,
          ),
        };
      }
      return { ok: true, bytesWritten: this.position };
    } catch (error) {
      return {
        ok: false,
        bytesWritten: this.position,
        error: diskError(error, this.options.partialPath, this.position),
      };
    }
  }

  async flush(): Promise<OperationError | null> {
    if (this.handle === null) {
      return null;
    }
    try {
      await this.handle.sync();
      return null;
    } catch (error) {
      return diskError(error, this.options.partialPath, this.position);
    }
  }

  async closeHandle(): Promise<void> {
    if (this.handle === null) {
      return;
    }
    await this.handle.close();
    this.handle = null;
  }

  get hasOpenHandle(): boolean {
    return this.handle !== null;
  }

  async commit(): Promise<OperationError | null> {
    try {
      await this.closeHandle();
      await rename(this.options.partialPath, this.options.finalPath);
      this.committed = true;
      return null;
    } catch (error) {
      return diskError(error, this.options.partialPath, this.position);
    }
  }

  async abort(): Promise<void> {
    await this.closeHandle();
  }

  /** Verified managed deletion returns every charge taken for this data file. */
  releaseQuota(): void {
    for (const reservation of this.reservations.splice(0)) {
      this.options.quota.release(reservation);
    }
  }

  async removeFiles(): Promise<boolean> {
    let removed = true;
    for (const path of [this.options.partialPath, this.options.finalPath]) {
      try {
        await removeManagedFile(this.options.root, path);
      } catch {
        removed = false;
      }
    }
    return removed;
  }
}
