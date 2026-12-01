/**
 * @license
 * SPDX-License-Identifier: Apache-2.0
 */

/**
 * Installation-scoped artifact catalog recovered from disk.
 *
 * Startup reconciliation never fabricates completeness, an origin or replay
 * authority. Existing bytes are always charged at their actual size, including
 * bytes whose manifest is unreadable. A manifest that cannot be parsed is kept
 * and its data is retained as anonymous evidence, a manifest that disagrees with
 * its data is downgraded to `uncertain`, and a downgrade that cannot be persisted
 * is reported as this-process state rather than durable state.
 */

import { createHash } from 'node:crypto';
import {
  open as openFile,
  opendir,
  readFile,
  rename,
  stat,
} from 'node:fs/promises';
import { join } from 'node:path';

import type {
  ArtifactManifest,
  ArtifactOrigin,
  ArtifactReceipt,
  ArtifactState,
  Iso8601,
  RetryTimestamp,
  StreamRef,
} from '../types.js';
import type { ManagedRoot } from './paths.js';
import {
  artifactFiles,
  managedPath,
  MANIFEST_SUFFIX,
  removeManagedFile,
} from './paths.js';
import type { ArtifactQuota } from './quota.js';
import {
  ManifestError,
  readManifestFile,
  writeManifestAtomic,
} from './manifest.js';
import {
  isoFromRetry,
  receiptFor,
  resolveRetentionDeadline,
} from './retention.js';
import type { TimingCharge } from '../output/timing-ledger.js';
import type { OutputStoreContext } from '../output-contract.js';
import { observeOutputError } from '../output/observer.js';
import { isArtifactOrigin } from '../validation.js';

const ARTIFACT_ID = /^[0-9a-f]{32}$/;
const MAX_READ_PINS = 8;

export interface StoredArtifact {
  manifest: ArtifactManifest;
  readonly dataPath: string;
  readonly manifestPath: string;
  readonly timingPath: string;
  readonly gapPath: string;
  readonly originPath: string;
  pins: number;
  pinDeadline: RetryTimestamp | null;
  /** Bytes this record currently charges to the installation quota. */
  chargedBytes: number;
  /** Actual durable timing-index bytes and their ledger charge. */
  timingBytes: number;
  timingCharge: TimingCharge | null;
  /** Actual gap sidecar bytes and their disk-ledger scope. */
  gapBytes: number;
  /** True while a release/expiry deletion owns this record. */
  deleting: boolean;
}

export interface OrphanEvidence {
  readonly artifactId: string;
  readonly dataPath: string | null;
  readonly extraPaths: readonly string[];
  readonly bytes: number;
  readonly reconciledAt: RetryTimestamp;
  retentionDeadline: RetryTimestamp | null;
}

export interface CatalogOptions {
  readonly diagnostics?: OutputStoreContext['diagnostics'];
  readonly root: ManagedRoot;
  readonly installationId: string;
  readonly hostId: string;
  readonly retentionMs: number;
  readonly readPinMs: number;
  readonly now: () => RetryTimestamp;
  readonly quota: ArtifactQuota;
  /** Configured record budget: the recovery enumeration cap. */
  readonly maxRecoveryRecords: number;
  /** Installation-wide concurrent read/export pin bound. */
  readonly maxActivePins: number;
}

export interface CatalogLoadReport {
  readonly warnings: string[];
  readonly quarantined: string[];
  readonly orphans: number;
  /** False when the bounded enumeration could not establish complete accounting. */
  readonly complete: boolean;
}

export interface CatalogDiagnosticSnapshot {
  readonly artifactCount: number;
  readonly orphanEvidence: number;
  /** Minimum scheduled expiry of charged records, including overdue tombstones. */
  readonly oldestExpiresAt: Iso8601 | null;
}

export interface ArtifactPin {
  readonly receiptId: string;
  release(): void;
}

export function originKey(origin: ArtifactOrigin): string {
  const resource =
    origin.kind === 'operation'
      ? `operation:${origin.operationId}`
      : `endpoint:${origin.endpointId}`;
  return [
    resource,
    String(origin.streamNumber),
    origin.direction,
    origin.owner.hostId,
    origin.owner.brokerInstance,
    origin.owner.sessionId,
    String(origin.owner.generation),
  ].join('|');
}

async function sizeOf(
  path: string,
  onFailure: (error: unknown) => void,
): Promise<number | null> {
  try {
    const info = await stat(path);
    return info.isFile() ? info.size : null;
  } catch (error) {
    onFailure(error);
    return null;
  }
}

async function digestOf(
  path: string,
  retainClose: (retry: () => Promise<void>) => void,
  onFailure: (error: unknown) => void,
): Promise<string | null> {
  const hash = createHash('sha-256');
  let handle;
  let digest: string | null = null;
  try {
    handle = await openFile(path, 'r');
    const buffer = Buffer.allocUnsafe(65_536);
    for (;;) {
      const { bytesRead } = await handle.read(buffer, 0, buffer.length, null);
      if (bytesRead === 0) {
        break;
      }
      hash.update(buffer.subarray(0, bytesRead));
    }
    digest = hash.digest('hex');
  } catch (error) {
    onFailure(error);
    digest = null;
  } finally {
    if (handle !== undefined) {
      try {
        await handle.close();
      } catch (error) {
        onFailure(error);
        const owned = handle;
        retainClose(() => owned.close());
        digest = null;
      }
    }
  }
  return digest;
}

export class ArtifactCatalog {
  private readonly records = new Map<string, StoredArtifact>();
  private readonly writes = new Map<
    string,
    { tail: Promise<void>; count: number; origin: ArtifactOrigin }
  >();
  private readonly retainedReads = new Map<
    string,
    {
      artifactId: string;
      origin: ArtifactOrigin | null;
      close: () => Promise<void>;
      retiring: Promise<void> | null;
    }
  >();
  private retainedReadSeq = 0;
  private readonly pendingHandles = new Map<
    string,
    {
      origin: ArtifactOrigin;
      close: () => Promise<void>;
      retiring: Promise<void> | null;
      callerReports: boolean;
    }
  >();
  private totalPins = 0;
  private pinsAccepted = true;
  private readonly originIndex = new Map<string, string>();
  private readonly evidence = new Map<string, OrphanEvidence>();
  private recoveryAccountingComplete = true;

  private constructor(private readonly options: CatalogOptions) {}

  private observeRecovery(
    error: unknown,
    origin: ArtifactOrigin | null = null,
    phase: 'artifact' | 'cleanup' = 'artifact',
    optionalAbsence = phase !== 'cleanup',
  ): void {
    if (
      optionalAbsence &&
      ((error as NodeJS.ErrnoException | null)?.code === 'ENOENT' ||
        (error instanceof ManifestError &&
          (error.reason === 'missing' ||
            error.reason === 'unsupported-version')))
    )
      return;
    observeOutputError(
      this.options.diagnostics,
      origin !== null && isArtifactOrigin(origin) ? origin : null,
      error,
      phase,
    );
  }

  private sizeOf(
    path: string,
    origin: ArtifactOrigin | null = null,
  ): Promise<number | null> {
    return sizeOf(path, (error) => {
      if ((error as NodeJS.ErrnoException | null)?.code !== 'ENOENT')
        this.recoveryAccountingComplete = false;
      this.observeRecovery(error, origin);
    });
  }

  static async load(
    options: CatalogOptions,
  ): Promise<{ catalog: ArtifactCatalog; report: CatalogLoadReport }> {
    const catalog = new ArtifactCatalog(options);
    const report = await catalog.scan();
    return { catalog, report };
  }

  private async scan(): Promise<CatalogLoadReport> {
    const warnings: string[] = [];
    const quarantined: string[] = [];
    const grouped = new Map<string, Set<string>>();
    let complete = true;
    let limited = false;

    // Stream the directory: awaiting one entry at a time keeps enumeration
    // bounded, and the configured record budget is the cap we honour. Stopping
    // early leaves accounting incomplete, which the store reports and refuses
    // fresh admission against instead of pretending free quota exists.
    let directory;
    try {
      directory = await opendir(this.options.root.directory);
    } catch (error) {
      this.observeRecovery(error);
      if ((error as NodeJS.ErrnoException | null)?.code !== 'ENOENT')
        complete = false;
      directory = null;
    }
    if (directory !== null) {
      try {
        for await (const entry of directory) {
          const id = entry.name.slice(0, 32);
          if (!ARTIFACT_ID.test(id)) {
            continue;
          }
          let names = grouped.get(id);
          if (names === undefined) {
            if (grouped.size >= this.options.maxRecoveryRecords) {
              complete = false;
              limited = true;
              break;
            }
            names = new Set<string>();
            grouped.set(id, names);
          }
          names.add(entry.name);
        }
      } catch (error) {
        this.observeRecovery(error);
        throw error;
      }
    }
    if (limited) {
      warnings.push(
        'artifact metadata enumeration reached the configured record budget; quota reconstruction is incomplete and fresh captures are refused until the directory is reconciled',
      );
    }

    for (const id of [...grouped.keys()].sort()) {
      const names = grouped.get(id) as Set<string>;
      const files = artifactFiles(id);
      if (names.has(files.manifest)) {
        await this.loadOne(
          id,
          files,
          join(this.options.root.directory, files.manifest),
          names,
          warnings,
          quarantined,
        );
      } else {
        await this.reconcileOrphan(id, files, names, warnings);
      }
    }
    return {
      warnings,
      quarantined,
      orphans: this.evidence.size,
      complete: complete && this.recoveryAccountingComplete,
    };
  }

  private async loadOne(
    id: string,
    files: ReturnType<typeof artifactFiles>,
    manifestPath: string,
    present: ReadonlySet<string>,
    warnings: string[],
    quarantined: string[],
  ): Promise<void> {
    const readId = files.manifest.slice(0, -MANIFEST_SUFFIX.length);
    let manifest: ArtifactManifest;
    try {
      manifest = await readManifestFile(manifestPath, (close) => {
        this.retainRead(readId, close);
      });
      // A receipt is installation-scoped and host-bound: a directory copied from
      // another installation is reported and preserved as evidence, never opened
      // as if its receipts belonged here (artifacts.md sections 1 and 8).
      if (
        manifest.installationId !== this.options.installationId ||
        manifest.hostId !== this.options.hostId
      )
        throw new ManifestError(
          'manifest belongs to another installation or host',
          'foreign',
        );
      for (const retained of this.retainedReads.values()) {
        if (retained.artifactId === readId) {
          retained.origin = manifest.origin;
        }
      }
    } catch (error) {
      this.observeRecovery(error);
      const reason = error instanceof ManifestError ? error.reason : 'corrupt';
      // The data is preserved and charged; the unreadable metadata is retained
      // as evidence instead of being renamed away and forgotten.
      const dataBytes =
        (await this.sizeOf(join(this.options.root.directory, files.data))) ?? 0;
      const partialBytes =
        (await this.sizeOf(join(this.options.root.directory, files.partial))) ??
        0;
      const timingBytes =
        (await this.sizeOf(join(this.options.root.directory, files.timing))) ??
        0;
      const bytes = dataBytes + partialBytes + timingBytes;
      const now = this.options.now();
      this.evidence.set(id, {
        artifactId: id,
        dataPath:
          dataBytes > 0
            ? join(this.options.root.directory, files.data)
            : partialBytes > 0
              ? join(this.options.root.directory, files.partial)
              : null,
        extraPaths: [
          manifestPath,
          ...(timingBytes > 0
            ? [join(this.options.root.directory, files.timing)]
            : []),
        ],
        bytes,
        reconciledAt: now,
        retentionDeadline: now + this.options.retentionMs,
      });
      this.options.quota.chargeRecovered(bytes, null);
      quarantined.push(`${manifestPath}:${reason}`);
      warnings.push(
        `${files.manifest}: ${reason}; data preserved as unaddressable evidence (${bytes} bytes charged)`,
      );
      return;
    }

    let changed = false;
    const dataPath = join(this.options.root.directory, files.data);
    const dataBytes = await this.sizeOf(dataPath, manifest.origin);
    if (manifest.state === 'complete' || manifest.state === 'partial') {
      if (dataBytes === null || dataBytes !== manifest.byteRange.end) {
        manifest = {
          ...manifest,
          state: 'uncertain',
          reconciledAt: this.options.now(),
          byteRange: {
            start: 0,
            end:
              dataBytes === null
                ? 0
                : Math.min(dataBytes, manifest.data.reservedBytes),
          },
          digest:
            manifest.digest ??
            (await this.digestRecordAt(files.data, manifest)),
        };
        changed = true;
        warnings.push(
          `${files.manifest}: data disagreed with metadata; state uncertain`,
        );
      } else if (manifest.digest !== null) {
        // artifacts.md section 1 and ART-02: `complete` holds only while any
        // recorded digest verifies. A digest that no longer matches, or bytes
        // that cannot be read to check it, downgrade the record to uncertain;
        // the recorded digest is kept as the producer's claim.
        const actual = await this.digestRecordAt(files.data, manifest);
        if (actual === null || actual.hex !== manifest.digest.hex) {
          manifest = {
            ...manifest,
            state: 'uncertain',
            reconciledAt: this.options.now(),
          };
          changed = true;
          warnings.push(
            actual === null
              ? `${files.manifest}: recorded digest could not be verified; state uncertain`
              : `${files.manifest}: recorded digest does not match the data; state uncertain`,
          );
        }
      }
    }
    if (manifest.retentionDeadline === null) {
      const deadline = resolveRetentionDeadline(
        manifest,
        this.options.retentionMs,
      );
      if (deadline !== null) {
        manifest = {
          ...manifest,
          retentionDeadline: deadline,
          expiresAt: isoFromRetry(deadline),
        };
        changed = true;
      }
    }
    if (changed) {
      try {
        await this.writeMetadata(manifestPath, manifest);
      } catch (error) {
        this.observeRecovery(error, manifest.origin, 'artifact', false);
        warnings.push(
          `${files.manifest}: reconciliation is not durable; the reported state is this process only`,
        );
      }
    }

    const timingBytes =
      (await this.sizeOf(
        join(this.options.root.directory, files.timing),
        manifest.origin,
      )) ?? 0;
    const gapBytes =
      (await this.sizeOf(
        join(this.options.root.directory, files.gaps),
        manifest.origin,
      )) ?? 0;
    const chargedBytes = (dataBytes ?? 0) + timingBytes + gapBytes;
    const record: StoredArtifact = {
      manifest,
      dataPath,
      manifestPath,
      timingPath: join(this.options.root.directory, files.timing),
      gapPath: join(this.options.root.directory, files.gaps),
      originPath: join(this.options.root.directory, files.origin),
      pins: 0,
      pinDeadline: null,
      chargedBytes,
      timingBytes,
      timingCharge:
        timingBytes > 0
          ? {
              bytes: timingBytes,
              streamKey: originKey(manifest.origin),
              requestId: manifest.origin.requestId,
              sessionKey: `${manifest.origin.owner.sessionId}#${manifest.origin.owner.generation}`,
            }
          : null,
      gapBytes,
      deleting: false,
    };
    this.records.set(id, record);
    this.originIndex.set(originKey(manifest.origin), id);
    this.options.quota.chargeRecovered(chargedBytes, manifest.origin.requestId);
  }

  private async digestRecordAt(
    file: string,
    manifest: ArtifactManifest,
  ): Promise<{ algorithm: 'sha-256'; hex: string } | null> {
    const hex = await digestOf(
      join(this.options.root.directory, file),
      (close) => {
        this.pendingHandles.set(manifest.artifactId, {
          origin: manifest.origin,
          close,
          retiring: null,
          callerReports: false,
        });
      },
      (error) => this.observeRecovery(error, manifest.origin),
    );
    return hex === null ? null : { algorithm: 'sha-256', hex };
  }

  private async reconcileOrphan(
    id: string,
    files: ReturnType<typeof artifactFiles>,
    present: ReadonlySet<string>,
    warnings: string[],
  ): Promise<void> {
    const dataName = present.has(files.data)
      ? files.data
      : present.has(files.partial)
        ? files.partial
        : null;
    if (dataName === null) {
      // A timing sidecar with neither data nor a manifest has no reader and no
      // retained output behind it; it is managed clutter, not evidence.
      // An origin sidecar written before its data file was created is the
      // same clutter: a crash before the first data byte left nothing to read.
      for (const extra of [files.timing, files.gaps, files.origin]) {
        if (present.has(extra)) {
          try {
            await removeManagedFile(
              this.options.root,
              join(this.options.root.directory, extra),
            );
            warnings.push(`${extra}: orphan sidecar removed`);
          } catch (error) {
            // Residual storage has not been measured or proved absent. Keep
            // aggregate accounting incomplete until startup can reconcile it.
            this.recoveryAccountingComplete = false;
            this.observeRecovery(error, null, 'artifact', false);
            warnings.push(`${extra}: orphan sidecar deletion remains pending`);
          }
        }
      }
      return;
    }
    const dataPath = join(this.options.root.directory, dataName);
    const bytes = (await this.sizeOf(dataPath)) ?? 0;
    const timingBytes =
      (await this.sizeOf(join(this.options.root.directory, files.timing))) ?? 0;
    const reconciledAt = this.options.now();

    let origin: ArtifactOrigin | null = null;
    if (present.has(files.origin)) {
      try {
        const raw = JSON.parse(
          await readFile(
            join(this.options.root.directory, files.origin),
            'utf8',
          ),
        ) as { origin?: unknown };
        const candidate = raw.origin;
        // The sidecar is provenance written by this installation at data
        // creation. A malformed or foreign origin is never adopted; the data
        // stays charged as anonymous evidence instead.
        if (
          isArtifactOrigin(candidate) &&
          candidate.owner.hostId === this.options.hostId
        ) {
          origin = candidate;
        } else if (candidate !== undefined && candidate !== null) {
          warnings.push(
            `${files.origin}: origin sidecar is not a valid origin for this host; ignored`,
          );
        }
      } catch (error) {
        this.observeRecovery(error);
        origin = null;
      }
    }

    if (origin === null) {
      this.registerEvidence(id, dataPath, bytes + timingBytes, reconciledAt, [
        ...(timingBytes > 0
          ? [join(this.options.root.directory, files.timing)]
          : []),
      ]);
      warnings.push(
        `${id}: recovered data without manifest identity; not addressable`,
      );
      return;
    }

    const digest = await digestOf(
      dataPath,
      (close) => {
        this.pendingHandles.set(id, {
          origin,
          close,
          retiring: null,
          callerReports: false,
        });
      },
      (error) => this.observeRecovery(error, origin),
    );
    const base: ArtifactManifest = {
      schemaVersion: 1,
      artifactId: id,
      installationId: this.options.installationId,
      hostId: this.options.hostId,
      producer: {
        brokerInstance: origin.owner.brokerInstance,
        workerIncarnation: origin.workerIncarnation,
        backend: 'node-reference',
        version: 'reconciled',
      },
      origin,
      byteRange: { start: 0, end: bytes },
      state: 'uncertain',
      digest: digest === null ? null : { algorithm: 'sha-256', hex: digest },
      mediaType: 'application/octet-stream',
      createdAt: isoFromRetry(reconciledAt),
      operationTerminalAt: null,
      finalizedAt: null,
      reconciledAt,
      retentionDeadline: null,
      expiresAt: null,
      releasedAt: null,
      cleanup: { scope: null, complete: false },
      data: { file: files.data, reservedBytes: bytes },
      partialFile: present.has(files.partial) ? files.partial : null,
    };
    const deadline = resolveRetentionDeadline(base, this.options.retentionMs);
    const manifest: ArtifactManifest = {
      ...base,
      retentionDeadline: deadline,
      expiresAt: deadline === null ? null : isoFromRetry(deadline),
    };
    const manifestPath = join(this.options.root.directory, files.manifest);
    try {
      await this.writeMetadata(manifestPath, manifest);
    } catch (error) {
      this.observeRecovery(error, origin, 'artifact', false);
      this.registerEvidence(id, dataPath, bytes + timingBytes, reconciledAt, [
        ...(timingBytes > 0
          ? [join(this.options.root.directory, files.timing)]
          : []),
      ]);
      warnings.push(
        `${files.manifest}: recovery manifest could not be persisted; data remains unaddressable`,
      );
      return;
    }
    if (dataName === files.partial) {
      await rename(
        dataPath,
        join(this.options.root.directory, files.data),
      ).catch((error: unknown) =>
        this.observeRecovery(error, origin, 'artifact', false),
      );
    }
    const gapBytes =
      (await this.sizeOf(
        join(this.options.root.directory, files.gaps),
        origin,
      )) ?? 0;
    const record: StoredArtifact = {
      manifest,
      dataPath: join(this.options.root.directory, files.data),
      manifestPath,
      timingPath: join(this.options.root.directory, files.timing),
      gapPath: join(this.options.root.directory, files.gaps),
      originPath: join(this.options.root.directory, files.origin),
      pins: 0,
      pinDeadline: null,
      chargedBytes: bytes + timingBytes + gapBytes,
      timingBytes,
      timingCharge:
        timingBytes > 0
          ? {
              bytes: timingBytes,
              streamKey: originKey(origin),
              requestId: origin.requestId,
              sessionKey: `${origin.owner.sessionId}#${origin.owner.generation}`,
            }
          : null,
      gapBytes,
      deleting: false,
    };
    this.records.set(id, record);
    this.originIndex.set(originKey(origin), id);
    // Charge exactly what the record will return on deletion (chargedBytes),
    // including any recovered gap sidecar.
    this.options.quota.chargeRecovered(
      bytes + timingBytes + gapBytes,
      origin.requestId,
    );
    warnings.push(`${files.manifest}: reconciled recovered data as uncertain`);
  }

  private registerEvidence(
    id: string,
    dataPath: string,
    bytes: number,
    reconciledAt: RetryTimestamp,
    extraPaths: readonly string[],
  ): void {
    this.evidence.set(id, {
      artifactId: id,
      dataPath,
      extraPaths,
      bytes,
      reconciledAt,
      retentionDeadline: reconciledAt + this.options.retentionMs,
    });
    this.options.quota.chargeRecovered(bytes, null);
  }

  get(receiptId: string): StoredArtifact | undefined {
    return this.records.get(receiptId);
  }

  getByOrigin(origin: ArtifactOrigin): StoredArtifact | undefined {
    const id = this.originIndex.get(originKey(origin));
    return id === undefined ? undefined : this.records.get(id);
  }

  findByStream(stream: StreamRef): StoredArtifact | undefined {
    let best: StoredArtifact | undefined;
    for (const record of this.records.values()) {
      const origin = record.manifest.origin;
      if (
        origin.owner.hostId !== stream.owner.hostId ||
        origin.owner.brokerInstance !== stream.owner.brokerInstance ||
        origin.owner.sessionId !== stream.owner.sessionId ||
        origin.owner.generation !== stream.owner.generation ||
        origin.streamNumber !== stream.streamNumber ||
        origin.direction !== stream.direction
      ) {
        continue;
      }
      if (origin.kind === 'operation') {
        if (stream.operationId !== origin.operationId) {
          continue;
        }
      } else if (stream.endpointId !== origin.endpointId) {
        continue;
      }
      if (
        best === undefined ||
        best.manifest.createdAt <= record.manifest.createdAt
      ) {
        best = record;
      }
    }
    return best;
  }

  all(): StoredArtifact[] {
    return [...this.records.values()].sort((a, b) =>
      a.manifest.artifactId.localeCompare(b.manifest.artifactId),
    );
  }

  /**
   * Observe known records without scanning, pruning, renewing or reconciling.
   * A released/expired state alone does not return storage ownership: charged
   * tombstones and overdue records remain eligible until their charge is gone.
   */
  diagnosticSnapshot(): CatalogDiagnosticSnapshot {
    let oldestExpiresAt: Iso8601 | null = null;
    let oldestMilliseconds = Infinity;
    for (const record of this.records.values()) {
      const expiresAt = record.manifest.expiresAt;
      if (record.chargedBytes <= 0 || expiresAt === null) continue;
      const milliseconds = Date.parse(expiresAt);
      if (milliseconds < oldestMilliseconds) {
        oldestMilliseconds = milliseconds;
        oldestExpiresAt = expiresAt;
      }
    }
    return {
      artifactCount: this.records.size,
      orphanEvidence: this.evidence.size,
      oldestExpiresAt,
    };
  }

  orphanEvidence(): OrphanEvidence[] {
    return [...this.evidence.values()];
  }

  async upsert(manifest: ArtifactManifest): Promise<void> {
    return this.serializeWrite(manifest, async () => {
      const previous = this.records.get(manifest.artifactId)?.manifest;
      if (previous?.state === 'released' || previous?.state === 'expired') {
        // A delayed producing-capture update cannot resurrect a tombstone.
        return;
      }
      if (previous !== undefined) {
        // Lifecycle facts are selected once. Concurrent cleanup/terminal
        // snapshots must not erase anchors already durably published.
        manifest = {
          ...manifest,
          operationTerminalAt:
            previous.operationTerminalAt ?? manifest.operationTerminalAt,
          finalizedAt: previous.finalizedAt ?? manifest.finalizedAt,
          reconciledAt: previous.reconciledAt ?? manifest.reconciledAt,
          retentionDeadline:
            previous.retentionDeadline ?? manifest.retentionDeadline,
          expiresAt:
            previous.retentionDeadline === null
              ? manifest.expiresAt
              : previous.expiresAt,
          cleanup: {
            scope: manifest.cleanup.scope ?? previous.cleanup.scope,
            complete: previous.cleanup.complete || manifest.cleanup.complete,
          },
        };
      }
      const files = artifactFiles(manifest.artifactId);
      const manifestPath = join(this.options.root.directory, files.manifest);
      try {
        await this.writeMetadata(manifestPath, manifest);
      } catch (error) {
        // Bytes and quota still have an owner even when metadata persistence
        // fails. Keep discoverable this-process evidence with honest certainty.
        this.remember({ ...manifest, state: 'uncertain' });
        throw error;
      }
      this.remember(manifest);
    });
  }

  private serializeWrite(
    manifest: ArtifactManifest,
    run: () => Promise<void>,
  ): Promise<void> {
    const id = manifest.artifactId;
    let owner = this.writes.get(id);
    if (owner === undefined) {
      owner = { tail: Promise.resolve(), count: 0, origin: manifest.origin };
      this.writes.set(id, owner);
    }
    if (owner.count >= 8)
      return Promise.reject(
        new Error('Bounded artifact metadata writes are occupied.'),
      );
    owner.count += 1;
    const held = owner;
    const operation = held.tail.catch(() => undefined).then(run);
    const tail = operation.finally(() => {
      held.count -= 1;
      if (held.count === 0) this.writes.delete(id);
    });
    held.tail = tail;
    return tail;
  }

  private retainRead(readId: string, close: () => Promise<void>): void {
    // Key by a sequence so two failed reads of the same manifest cannot
    // overwrite and leak each other's retained handle.
    this.retainedReadSeq += 1;
    this.retainedReads.set(`${readId}\u0000${this.retainedReadSeq}`, {
      artifactId: readId,
      origin: null,
      close,
      retiring: null,
    });
  }

  private retireRead(
    readId: string,
    owner: {
      origin: ArtifactOrigin | null;
      close: () => Promise<void>;
      retiring: Promise<void> | null;
    },
  ): Promise<void> {
    owner.retiring ??= owner
      .close()
      .then(() => {
        this.retainedReads.delete(readId);
      })
      .catch((error: unknown) => {
        this.observeRecovery(error, owner.origin, 'cleanup');
        throw error;
      })
      .finally(() => {
        owner.retiring = null;
      });
    return owner.retiring;
  }

  /** A retained metadata read handle is owned I/O until its close succeeds. */
  retainedReadCount(): number {
    return this.retainedReads.size;
  }

  private async writeMetadata(
    path: string,
    manifest: ArtifactManifest,
  ): Promise<void> {
    const pending = this.pendingHandles.get(manifest.artifactId);
    if (pending !== undefined) {
      await this.retireHandle(manifest.artifactId, pending, true);
      if (this.pendingHandles.has(manifest.artifactId))
        throw new Error('Artifact metadata handle cleanup is pending.');
    }
    await writeManifestAtomic(path, manifest, (close) => {
      this.pendingHandles.set(manifest.artifactId, {
        origin: manifest.origin,
        close,
        retiring: null,
        callerReports: false,
      });
    });
  }

  private retireHandle(
    id: string,
    owner: {
      origin: ArtifactOrigin;
      close: () => Promise<void>;
      retiring: Promise<void> | null;
      callerReports: boolean;
    },
    callerReports = false,
  ): Promise<void> {
    if (owner.retiring === null) {
      owner.callerReports = callerReports;
      let failure: unknown;
      let failed = false;
      owner.retiring = owner
        .close()
        .then(() => {
          this.pendingHandles.delete(id);
        })
        .catch((error: unknown) => {
          failed = true;
          failure = error;
          throw error;
        })
        .finally(() => {
          // Decide reporting immediately before releasing this exact task slot.
          // A metadata writer joining it owns the propagated failure instead.
          const report = failed && !owner.callerReports;
          owner.retiring = null;
          owner.callerReports = false;
          if (report) this.observeRecovery(failure, owner.origin, 'cleanup');
        });
    } else if (callerReports) owner.callerReports = true;
    return owner.retiring;
  }

  /** No deadline forgets a failed metadata close or an active atomic write. */
  async settleIo(): Promise<void> {
    await Promise.allSettled(
      [...this.writes.values()].map((owner) => owner.tail),
    );
    await Promise.allSettled(
      [...this.pendingHandles].map(([id, owner]) =>
        this.retireHandle(id, owner),
      ),
    );
    await Promise.allSettled(
      [...this.retainedReads].map(([id, owner]) => this.retireRead(id, owner)),
    );
  }

  pendingIoOrigins(): ArtifactOrigin[] {
    const origins = new Map<string, ArtifactOrigin>();
    for (const [id, owner] of this.writes) origins.set(id, owner.origin);
    for (const [id, owner] of this.pendingHandles)
      origins.set(id, owner.origin);
    for (const owner of this.retainedReads.values())
      if (owner.origin !== null) origins.set(owner.artifactId, owner.origin);
    return [...origins.values()];
  }

  metadataCloseInFlight(receiptId: string): boolean {
    return this.pendingHandles.get(receiptId)?.retiring != null;
  }

  ownsIo(receiptId: string): boolean {
    return (
      this.writes.has(receiptId) ||
      this.pendingHandles.has(receiptId) ||
      [...this.retainedReads.values()].some(
        (owner) => owner.artifactId === receiptId,
      )
    );
  }

  async settleWrites(receiptId: string): Promise<void> {
    await this.writes.get(receiptId)?.tail.catch(() => undefined);
  }

  private remember(manifest: ArtifactManifest): void {
    const files = artifactFiles(manifest.artifactId);
    const manifestPath = join(this.options.root.directory, files.manifest);
    const existing = this.records.get(manifest.artifactId);
    if (existing !== undefined) {
      // Pins close over this exact record. Replacing it would strand releases
      // on an obsolete object and lose concurrent deletion ownership.
      existing.manifest = manifest;
      this.originIndex.set(originKey(manifest.origin), manifest.artifactId);
      return;
    }
    const record: StoredArtifact = {
      manifest,
      dataPath: join(this.options.root.directory, files.data),
      manifestPath,
      timingPath: join(this.options.root.directory, files.timing),
      originPath: join(this.options.root.directory, files.origin),
      pins: 0,
      pinDeadline: null,
      chargedBytes: 0,
      timingBytes: 0,
      timingCharge: null,
      gapBytes: 0,
      deleting: false,
      gapPath: join(this.options.root.directory, files.gaps),
    };
    this.records.set(manifest.artifactId, record);
    this.originIndex.set(originKey(manifest.origin), manifest.artifactId);
  }

  /** Record the exact bytes this artifact currently charges to quota. */
  noteCharge(receiptId: string, bytes: number): void {
    const record = this.records.get(receiptId);
    if (record !== undefined) {
      record.chargedBytes = bytes;
    }
  }

  /** Move the timing-index ledger charge from the capture to the artifact. */
  noteTimingCharge(receiptId: string, charge: TimingCharge | null): void {
    const record = this.records.get(receiptId);
    if (record !== undefined) {
      record.timingCharge = charge;
      record.timingBytes = charge === null ? 0 : charge.bytes;
    }
  }

  /** Record the persisted gap-evidence sidecar size. */
  noteGapBytes(receiptId: string, bytes: number): void {
    const record = this.records.get(receiptId);
    if (record !== undefined) {
      record.gapBytes = bytes;
    }
  }

  /** Exact gap-evidence bytes still charged for a record. */
  gapBytes(receiptId: string): number {
    return this.records.get(receiptId)?.gapBytes ?? 0;
  }

  async persist(record: StoredArtifact): Promise<void> {
    const snapshot = record.manifest;
    await this.serializeWrite(snapshot, () =>
      this.writeMetadata(record.manifestPath, snapshot),
    );
  }

  remove(receiptId: string): void {
    const record = this.records.get(receiptId);
    if (record === undefined) {
      return;
    }
    this.records.delete(receiptId);
    const key = originKey(record.manifest.origin);
    if (this.originIndex.get(key) === receiptId) {
      this.originIndex.delete(key);
    }
  }

  receipt(
    record: StoredArtifact,
    pinnedUntil: string | null = null,
  ): ArtifactReceipt {
    return receiptFor(
      record.manifest,
      managedPath(this.options.root, record.manifest.data.file),
      pinnedUntil,
    );
  }

  /** Stop granting new read/export pins; existing pins keep their protection. */
  revokePins(): void {
    this.pinsAccepted = false;
  }

  get pinsRevoked(): boolean {
    return !this.pinsAccepted;
  }

  activePinCount(): number {
    return this.totalPins;
  }

  receiptsWithPins(): string[] {
    return this.all()
      .filter((record) => record.pins > 0)
      .map((record) => record.manifest.artifactId);
  }

  acquirePin(receiptId: string): ArtifactPin | null {
    const record = this.records.get(receiptId);
    if (record === undefined || record.deleting || !this.pinsAccepted) {
      return null;
    }
    if (
      record.pins >= MAX_READ_PINS ||
      this.totalPins >= this.options.maxActivePins
    ) {
      return null;
    }
    record.pins += 1;
    this.totalPins += 1;
    record.pinDeadline = this.options.now() + this.options.readPinMs;
    let released = false;
    return {
      receiptId,
      release: () => {
        if (released) {
          return;
        }
        released = true;
        record.pins = Math.max(0, record.pins - 1);
        this.totalPins = Math.max(0, this.totalPins - 1);
        if (record.pins === 0) {
          record.pinDeadline = null;
        }
      },
    };
  }

  /** Unreleased pins. A deadline never removes deletion protection by itself. */
  activePins(receiptId: string): number {
    return this.records.get(receiptId)?.pins ?? 0;
  }

  pinnedUntil(receiptId: string): string | null {
    const record = this.records.get(receiptId);
    if (
      record === undefined ||
      record.pins === 0 ||
      record.pinDeadline === null
    ) {
      return null;
    }
    return isoFromRetry(record.pinDeadline);
  }

  markDeleting(receiptId: string, deleting: boolean): void {
    const record = this.records.get(receiptId);
    if (record !== undefined) {
      record.deleting = deleting;
    }
  }

  list(request: { cursor?: string; state?: ArtifactState; pageMax: number }): {
    artifacts: ArtifactReceipt[];
    nextCursor: string | null;
  } {
    const ordered = this.all().filter(
      (record) =>
        !this.metadataCloseInFlight(record.manifest.artifactId) &&
        (request.state === undefined ||
          record.manifest.state === request.state),
    );
    let start = 0;
    if (request.cursor !== undefined) {
      const index = ordered.findIndex(
        (record) => record.manifest.artifactId === request.cursor,
      );
      start = index < 0 ? ordered.length : index + 1;
    }
    const page = ordered.slice(start, start + request.pageMax);
    const nextCursor =
      start + page.length < ordered.length && page.length > 0
        ? page[page.length - 1].manifest.artifactId
        : null;
    return {
      artifacts: page.map((record) =>
        this.receipt(record, this.pinnedUntil(record.manifest.artifactId)),
      ),
      nextCursor,
    };
  }

  expiredEvidence(now: RetryTimestamp): OrphanEvidence[] {
    return this.orphanEvidence().filter(
      (item) =>
        item.retentionDeadline !== null && item.retentionDeadline <= now,
    );
  }

  forgetEvidence(artifactId: string): void {
    this.evidence.delete(artifactId);
  }
}
