/**
 * @license
 * SPDX-License-Identifier: Apache-2.0
 */

/**
 * Durable ownership store for managed shell script materialization.
 *
 * The shell adapter plans a script in two phases: a pure plan and a
 * post-admission `materialize`. This store owns the durable side of that
 * boundary:
 *
 *  - `reserve` is pure and synchronous. It validates identity, charges planned
 *    script bytes plus a bounded manifest allowance in the injected artifact
 *    quota, and returns a lease whose directory is derived only from the
 *    operation id.
 *  - `prepare` runs only after durable admission. It creates the owned
 *    operation directory and writes the manifest (owner, request, operation,
 *    planned file name, bytes and hash) before the backend writes the script.
 *  - `cleanup` runs only with process-cleanup or never-dispatched proof. It
 *    verifies the root, directory and manifest identities, proves script
 *    absence and rejects unexpected files, then removes only its own manifest
 *    and empty directory. It never deletes the shell script and never uses a
 *    recursive removal.
 *
 * The backend writes the script into `lease.directory` using the file name
 * recorded in the manifest: `shell-<sha256(operationId).slice(0, 32)><ext>`.
 * Recovered ownership stays charged and visible through `pending`; recovery
 * never dispatches work, deletes files, or assumes a dead process. Incomplete
 * recovery blocks fresh reservations instead of undercounting.
 */

import { createHash } from 'node:crypto';
import { constants } from 'node:fs';
import { mkdir, open, readdir, lstat, rmdir, unlink } from 'node:fs/promises';
import type { FileHandle } from 'node:fs/promises';
import { isAbsolute, join, resolve } from 'node:path';

import type { ArtifactQuota, QuotaReservation } from './artifacts/quota.js';
import type { CleanupFacts } from './process-contract.js';
import type { OperationError, Owner } from './types.js';
import { isRequestId } from './validation.js';

export const SHELL_STORE_DIRECTORY = 'shell-scripts';
export const SHELL_STORE_MANIFEST_FILE = 'manifest.json';
/** Bounded metadata allowance charged with the planned script bytes. */
export const SHELL_STORE_METADATA_RESERVE_BYTES = 4_096;
/** Maximum manifest bytes accepted during startup recovery and cleanup. */
export const SHELL_STORE_MANIFEST_MAX_BYTES = 4_096;
/** Maximum total bytes walked during one startup recovery scan. */
export const SHELL_STORE_RECOVERY_MAX_BYTES = 64 * 1024 * 1024;

const OPERATION_DIRECTORY = /^op-[0-9a-f]{32}$/u;
const SHA256_HEX = /^[0-9a-f]{64}$/u;
const EXTENSIONS = new Set<ShellScriptExtension>([
  '.ps1',
  '.sh',
  '.zsh',
  '.cmd',
]);
const IDENTITY_MAX_BYTES = 256;

export type ShellScriptExtension = '.ps1' | '.sh' | '.zsh' | '.cmd';

export interface ShellStoreScript {
  readonly bytes: number;
  readonly sha256: string;
  readonly extension: ShellScriptExtension;
}

export interface ShellStoreReserveInput {
  readonly owner: Owner;
  readonly operationId: string;
  readonly requestId: string;
  readonly script: ShellStoreScript;
}

export interface ShellStoreCleanupProof {
  readonly scriptAbsent: boolean;
  readonly processCleanup: CleanupFacts;
}

export interface ShellStoreNeverDispatchedProof {
  readonly scriptAbsent: true;
  readonly neverDispatched: true;
}

export type ShellStoreProof =
  | ShellStoreCleanupProof
  | ShellStoreNeverDispatchedProof;

export interface ShellStoreCleanupOutcome {
  readonly complete: boolean;
  readonly pending: readonly string[];
}

export type ShellStoreResult<T> =
  | { readonly ok: true; readonly value: T }
  | { readonly ok: false; readonly error: OperationError };

export interface ShellStorePending {
  readonly operationId: string | null;
  readonly requestId: string | null;
  readonly directory: string;
  readonly reason: string;
}

export interface DurableShellLease {
  /** Stable owned directory, derived from the operation id only. */
  readonly directory: string;
  /** Persist the manifest. Call only after durable admission. */
  prepare(): Promise<ShellStoreResult<void>>;
  /** Release an unsubmitted reservation. Legal only before prepare. */
  rollbackUnsubmitted(): ShellStoreResult<void>;
  /** Remove the owned manifest/directory after exact cleanup proof. */
  cleanup(proof: ShellStoreProof): Promise<ShellStoreCleanupOutcome>;
}

export interface DurableShellStoreOptions {
  readonly directory: string;
  readonly quota: ArtifactQuota;
  readonly maxRecords: number;
}

interface FileIdentity {
  readonly dev: number;
  readonly ino: number;
  readonly birthtimeMs: number;
}

interface ShellManifest {
  readonly schemaVersion: 1;
  readonly kind: 'shell-script';
  readonly owner: Owner;
  readonly operationId: string;
  readonly requestId: string;
  readonly directory: string;
  readonly directoryIdentity: FileIdentity;
  readonly script: {
    readonly file: string;
    readonly bytes: number;
    readonly sha256: string;
    readonly extension: ShellScriptExtension;
  };
  readonly reservedBytes: number;
  readonly metadataReserveBytes: number;
}

type LiveState =
  | 'reserved'
  | 'preparing'
  | 'prepared'
  | 'prepare-failed'
  | 'cleanup-pending'
  | 'cleaned'
  | 'rolled-back';

interface LiveEntry {
  readonly kind: 'live';
  readonly key: string;
  readonly directory: string;
  readonly operationId: string;
  readonly requestId: string;
  readonly owner: Owner;
  readonly script: ShellStoreScript;
  readonly reservation: QuotaReservation;
  state: LiveState;
  identity: FileIdentity | null;
  manifestIdentity: FileIdentity | null;
  manifestHandle: FileHandle | null;
  manifestClose: Promise<boolean> | null;
  createdDirectory: boolean;
  manifestRemoved: boolean;
  preparePromise: Promise<ShellStoreResult<void>> | null;
  cleanupJob: Promise<ShellStoreCleanupOutcome> | null;
  closing: boolean;
  released: boolean;
}

interface RecoveredEntry {
  readonly kind: 'recovered';
  readonly key: string;
  readonly directory: string;
  readonly operationId: string | null;
  readonly requestId: string | null;
  readonly reason: string;
}

type StoreEntry = LiveEntry | RecoveredEntry;

function failure(
  code: OperationError['code'],
  phase: OperationError['phase'],
  message: string,
  extra: Partial<OperationError> = {},
): ShellStoreResult<never> {
  return {
    ok: false,
    error: { code, phase, message, retryable: false, ...extra },
  };
}

function success<T>(value: T): ShellStoreResult<T> {
  return { ok: true, value };
}

function sha256(value: string | Buffer): string {
  return createHash('sha256').update(value).digest('hex');
}

async function hashFile(
  path: string,
  maxBytes: number,
): Promise<{ bytes: number; sha256: string } | null> {
  let handle;
  try {
    handle = await open(path, constants.O_RDONLY | (constants.O_NOFOLLOW ?? 0));
  } catch {
    return null;
  }
  const hash = createHash('sha256');
  const buffer = Buffer.alloc(64 * 1024);
  let bytes = 0;
  let offset = 0;
  try {
    for (;;) {
      const { bytesRead } = await handle.read(buffer, 0, buffer.length, offset);
      if (bytesRead === 0) break;
      bytes += bytesRead;
      if (bytes > maxBytes) return null;
      hash.update(buffer.subarray(0, bytesRead));
      offset += bytesRead;
    }
    return { bytes, sha256: hash.digest('hex') };
  } catch {
    return null;
  } finally {
    await handle.close().catch(() => undefined);
  }
}

function boundedId(value: unknown): value is string {
  return (
    typeof value === 'string' &&
    value.length > 0 &&
    value.length <= IDENTITY_MAX_BYTES &&
    !value.includes('\0')
  );
}

function nonNegativeSafeInteger(value: unknown): value is number {
  return Number.isSafeInteger(value) && (value as number) >= 0;
}

function identityOf(stats: {
  dev: number;
  ino: number;
  birthtimeMs: number;
}): FileIdentity {
  return {
    dev: stats.dev,
    ino: stats.ino,
    birthtimeMs: stats.birthtimeMs,
  };
}

function sameIdentity(left: FileIdentity, right: FileIdentity): boolean {
  if (left.dev !== 0 || left.ino !== 0 || right.dev !== 0 || right.ino !== 0) {
    return left.dev === right.dev && left.ino === right.ino;
  }
  return left.birthtimeMs === right.birthtimeMs;
}

function sameOwner(left: Owner, right: Owner): boolean {
  return (
    left.hostId === right.hostId &&
    left.brokerInstance === right.brokerInstance &&
    left.sessionId === right.sessionId &&
    left.generation === right.generation
  );
}

function validOwner(owner: unknown): owner is Owner {
  if (typeof owner !== 'object' || owner === null) return false;
  const value = owner as Owner;
  return (
    boundedId(value.hostId) &&
    boundedId(value.brokerInstance) &&
    boundedId(value.sessionId) &&
    nonNegativeSafeInteger(value.generation)
  );
}

function scriptFile(
  operationId: string,
  extension: ShellScriptExtension,
): string {
  return `shell-${sha256(operationId).slice(0, 32)}${extension}`;
}

function manifestTemplate(
  input: ShellStoreReserveInput,
  directoryName: string,
  identity: FileIdentity,
): ShellManifest {
  return {
    schemaVersion: 1,
    kind: 'shell-script',
    owner: { ...input.owner },
    operationId: input.operationId,
    requestId: input.requestId,
    directory: directoryName,
    directoryIdentity: identity,
    script: {
      file: scriptFile(input.operationId, input.script.extension),
      bytes: input.script.bytes,
      sha256: input.script.sha256,
      extension: input.script.extension,
    },
    reservedBytes: input.script.bytes + SHELL_STORE_METADATA_RESERVE_BYTES,
    metadataReserveBytes: SHELL_STORE_METADATA_RESERVE_BYTES,
  };
}

function isPlainObject(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}

function parseManifest(raw: unknown): ShellManifest | null {
  if (!isPlainObject(raw)) return null;
  if (raw['schemaVersion'] !== 1 || raw['kind'] !== 'shell-script') return null;
  const owner = raw['owner'];
  if (!validOwner(owner)) return null;
  const operationId = raw['operationId'];
  const requestId = raw['requestId'];
  const directory = raw['directory'];
  if (
    !boundedId(operationId) ||
    !isRequestId(requestId) ||
    typeof directory !== 'string' ||
    !OPERATION_DIRECTORY.test(directory)
  ) {
    return null;
  }
  const identity = raw['directoryIdentity'];
  if (!isPlainObject(identity)) return null;
  const directoryIdentity: FileIdentity = {
    dev: identity['dev'] as number,
    ino: identity['ino'] as number,
    birthtimeMs: identity['birthtimeMs'] as number,
  };
  if (
    typeof directoryIdentity.dev !== 'number' ||
    !Number.isFinite(directoryIdentity.dev) ||
    typeof directoryIdentity.ino !== 'number' ||
    !Number.isFinite(directoryIdentity.ino) ||
    typeof directoryIdentity.birthtimeMs !== 'number' ||
    !Number.isFinite(directoryIdentity.birthtimeMs)
  ) {
    return null;
  }
  const script = raw['script'];
  if (!isPlainObject(script)) return null;
  const bytes = script['bytes'];
  const digest = script['sha256'];
  const extension = script['extension'];
  const file = script['file'];
  if (
    !nonNegativeSafeInteger(bytes) ||
    typeof digest !== 'string' ||
    !SHA256_HEX.test(digest) ||
    typeof extension !== 'string' ||
    !EXTENSIONS.has(extension as ShellScriptExtension) ||
    typeof file !== 'string' ||
    file !== scriptFile(operationId, extension as ShellScriptExtension)
  ) {
    return null;
  }
  const reservedBytes = raw['reservedBytes'];
  const metadataReserveBytes = raw['metadataReserveBytes'];
  if (
    !nonNegativeSafeInteger(reservedBytes) ||
    reservedBytes !== bytes + SHELL_STORE_METADATA_RESERVE_BYTES ||
    metadataReserveBytes !== SHELL_STORE_METADATA_RESERVE_BYTES
  ) {
    return null;
  }
  return {
    schemaVersion: 1,
    kind: 'shell-script',
    owner: { ...owner },
    operationId,
    requestId,
    directory,
    directoryIdentity,
    script: {
      file,
      bytes,
      sha256: digest,
      extension: extension as ShellScriptExtension,
    },
    reservedBytes,
    metadataReserveBytes,
  };
}

function proofProblem(proof: ShellStoreProof): string | null {
  if (!isPlainObject(proof)) return 'proof-invalid';
  if ('neverDispatched' in proof && proof.neverDispatched === true) {
    return proof.scriptAbsent === true ? null : 'script-absent-unproved';
  }
  if (proof.scriptAbsent !== true) return 'script-absent-unproved';
  const cleanup = (proof as ShellStoreCleanupProof).processCleanup;
  if (
    cleanup === undefined ||
    cleanup === null ||
    cleanup.complete !== true ||
    cleanup.certainty !== 'proved' ||
    !Array.isArray(cleanup.pending) ||
    cleanup.pending.length !== 0
  ) {
    return 'process-cleanup';
  }
  return null;
}

export class DurableShellStore {
  private readonly root: string;
  private readonly rootIdentity: FileIdentity;
  private readonly quota: ArtifactQuota;
  private readonly maxRecords: number;
  private readonly entries = new Map<string, StoreEntry>();
  private blockedReason: string | null = null;

  private constructor(
    root: string,
    rootIdentity: FileIdentity,
    options: DurableShellStoreOptions,
  ) {
    this.root = root;
    this.rootIdentity = rootIdentity;
    this.quota = options.quota;
    this.maxRecords = options.maxRecords;
  }

  static async open(
    options: DurableShellStoreOptions,
  ): Promise<DurableShellStore> {
    if (
      typeof options.directory !== 'string' ||
      options.directory.length === 0 ||
      !isAbsolute(options.directory) ||
      options.directory.includes('\0')
    ) {
      throw new RangeError(
        'the shell store directory must be an absolute path',
      );
    }
    if (
      !nonNegativeSafeInteger(options.maxRecords) ||
      !Number.isSafeInteger(options.maxRecords)
    ) {
      throw new RangeError('maxRecords must be an exact non-negative integer');
    }
    if (
      options.quota === undefined ||
      typeof options.quota.reserve !== 'function' ||
      typeof options.quota.release !== 'function' ||
      typeof options.quota.chargeRecovered !== 'function'
    ) {
      throw new RangeError('an ArtifactQuota instance is required');
    }
    const base = resolve(options.directory);
    const root = join(base, SHELL_STORE_DIRECTORY);
    await mkdir(root, { recursive: true, mode: 0o700 });
    const rootStat = await lstat(root);
    if (rootStat.isSymbolicLink() || !rootStat.isDirectory()) {
      throw new Error('the shell store root must be a real directory');
    }
    const store = new DurableShellStore(root, identityOf(rootStat), options);
    await store.recover();
    if (store.blockedReason !== null) {
      options.quota.markRecoveryIncomplete(
        `shell scripts: ${store.blockedReason}`,
      );
    }
    return store;
  }

  /** Pure and stable: the eventual script directory before capacity admission. */
  directoryFor(operationId: string): string {
    if (!boundedId(operationId)) {
      throw new RangeError('operationId must be a bounded non-empty string');
    }
    return join(this.root, `op-${sha256(operationId).slice(0, 32)}`);
  }

  reserve(input: ShellStoreReserveInput): ShellStoreResult<DurableShellLease> {
    if (this.blockedReason !== null) {
      return failure(
        'BACKEND_UNAVAILABLE',
        'artifact',
        `shell store recovery is incomplete: ${this.blockedReason}`,
        { retryable: true, dimension: 'shell-store.recovery' },
      );
    }
    if (!validOwner(input.owner)) {
      return failure(
        'ARGUMENT_INVALID',
        'artifact',
        'the shell owner is invalid',
      );
    }
    if (!boundedId(input.operationId)) {
      return failure(
        'ARGUMENT_INVALID',
        'artifact',
        'operationId must be bounded',
      );
    }
    if (!isRequestId(input.requestId)) {
      return failure('ARGUMENT_INVALID', 'artifact', 'requestId is invalid');
    }
    if (
      !nonNegativeSafeInteger(input.script.bytes) ||
      typeof input.script.sha256 !== 'string' ||
      !SHA256_HEX.test(input.script.sha256) ||
      !EXTENSIONS.has(input.script.extension)
    ) {
      return failure(
        'ARGUMENT_INVALID',
        'artifact',
        'the shell script plan is invalid',
      );
    }
    const directory = this.directoryFor(input.operationId);
    const key = directory.slice(this.root.length + 1);
    if (this.entries.has(key)) {
      return failure(
        'REQUEST_CONFLICT',
        'artifact',
        'this operation already owns a shell script directory',
        { dimension: 'shell-store.identity' },
      );
    }
    if (this.entries.size >= this.maxRecords) {
      return failure(
        'CAPACITY_EXCEEDED',
        'artifact',
        `the shell store holds ${this.entries.size} of ${this.maxRecords} records`,
        { retryable: true, dimension: 'shell-store.records' },
      );
    }
    const template = manifestTemplate(input, key, {
      dev: 0,
      ino: 0,
      birthtimeMs: 0,
    });
    if (
      Buffer.byteLength(`${JSON.stringify(template)}\n`, 'utf8') >
      SHELL_STORE_METADATA_RESERVE_BYTES
    ) {
      return failure(
        'ARGUMENT_INVALID',
        'artifact',
        'the shell manifest exceeds its reserved metadata bound',
        { dimension: 'shell-store.metadata' },
      );
    }
    const reserved = input.script.bytes + SHELL_STORE_METADATA_RESERVE_BYTES;
    const charged = this.quota.reserve(reserved, input.requestId);
    if (!charged.ok) return { ok: false, error: charged.error };
    const entry: LiveEntry = {
      kind: 'live',
      key,
      directory,
      operationId: input.operationId,
      requestId: input.requestId,
      owner: { ...input.owner },
      script: { ...input.script },
      reservation: charged.reservation,
      state: 'reserved',
      identity: null,
      manifestIdentity: null,
      manifestHandle: null,
      manifestClose: null,
      createdDirectory: false,
      manifestRemoved: false,
      preparePromise: null,
      cleanupJob: null,
      closing: false,
      released: false,
    };
    this.entries.set(key, entry);
    return success(new DurableShellLeaseHandle(this, entry));
  }

  pending(): readonly ShellStorePending[] {
    const pending: ShellStorePending[] = [];
    for (const entry of this.entries.values()) {
      if (entry.kind === 'recovered') {
        pending.push({
          operationId: entry.operationId,
          requestId: entry.requestId,
          directory: entry.directory,
          reason: entry.reason,
        });
        continue;
      }
      if (entry.state === 'cleaned' || entry.state === 'rolled-back') continue;
      pending.push({
        operationId: entry.operationId,
        requestId: entry.requestId,
        directory: entry.directory,
        reason: entry.state,
      });
    }
    if (this.blockedReason !== null) {
      pending.push({
        operationId: null,
        requestId: null,
        directory: this.root,
        reason: `recovery-incomplete:${this.blockedReason}`,
      });
    }
    pending.sort(
      (left, right) =>
        left.directory.localeCompare(right.directory) ||
        left.reason.localeCompare(right.reason),
    );
    return pending;
  }

  private async recover(): Promise<void> {
    let names;
    try {
      names = await readdir(this.root, { withFileTypes: true });
    } catch {
      this.blockedReason = 'root-unreadable';
      return;
    }
    names.sort((left, right) => left.name.localeCompare(right.name));
    if (names.length > this.maxRecords) {
      this.blockedReason = 'records-overflow';
    }
    let scannedBytes = 0;
    for (const dirent of names.slice(0, this.maxRecords)) {
      const directory = join(this.root, dirent.name);
      let stat;
      try {
        stat = await lstat(directory);
      } catch {
        this.blockedReason ??= 'entry-unreadable';
        this.entries.set(dirent.name, {
          kind: 'recovered',
          key: dirent.name,
          directory,
          operationId: null,
          requestId: null,
          reason: 'entry-unreadable',
        });
        continue;
      }
      if (stat.isSymbolicLink()) {
        this.blockedReason ??= 'symlink-rejected';
        this.entries.set(dirent.name, {
          kind: 'recovered',
          key: dirent.name,
          directory,
          operationId: null,
          requestId: null,
          reason: 'symlink-rejected',
        });
        continue;
      }
      if (!stat.isDirectory() || !OPERATION_DIRECTORY.test(dirent.name)) {
        scannedBytes += stat.size;
        if (scannedBytes <= SHELL_STORE_RECOVERY_MAX_BYTES) {
          this.quota.chargeRecovered(stat.size, null);
        }
        this.blockedReason ??= 'unexpected-entry';
        this.entries.set(dirent.name, {
          kind: 'recovered',
          key: dirent.name,
          directory,
          operationId: null,
          requestId: null,
          reason: 'unexpected-entry',
        });
        continue;
      }
      const walk = await this.walkDirectory(directory);
      if (walk.names.size === 0 && !walk.symlink) continue;
      scannedBytes += walk.bytes;
      if (scannedBytes > SHELL_STORE_RECOVERY_MAX_BYTES) {
        this.blockedReason ??= 'recovery-bytes';
        this.entries.set(dirent.name, {
          kind: 'recovered',
          key: dirent.name,
          directory,
          operationId: null,
          requestId: null,
          reason: 'recovery-bytes',
        });
        break;
      }
      const read = await this.readManifest(directory);
      if (read.manifest === null) {
        this.quota.chargeRecovered(walk.bytes, null);
        this.blockedReason ??= read.reason;
        this.entries.set(dirent.name, {
          kind: 'recovered',
          key: dirent.name,
          directory,
          operationId: null,
          requestId: null,
          reason: read.reason,
        });
        continue;
      }
      const manifest = read.manifest;
      const identityValid = sameIdentity(
        identityOf(stat),
        manifest.directoryIdentity,
      );
      const expected = scriptFile(
        manifest.operationId,
        manifest.script.extension,
      );
      const allowed = new Set([SHELL_STORE_MANIFEST_FILE, expected]);
      const unexpected = [...walk.names].filter((name) => !allowed.has(name));
      const scriptStat = walk.files.get(expected);
      const scriptSizeValid =
        scriptStat === undefined || scriptStat.size === manifest.script.bytes;
      let scriptHashValid = true;
      if (scriptStat !== undefined && scriptSizeValid) {
        const observed = await hashFile(
          join(directory, expected),
          manifest.script.bytes,
        );
        scriptHashValid =
          observed !== null &&
          observed.bytes === manifest.script.bytes &&
          observed.sha256 === manifest.script.sha256;
      }
      const consistent =
        manifest.directory === dirent.name &&
        manifest.script.file === expected &&
        identityValid &&
        unexpected.length === 0 &&
        !walk.symlink &&
        scriptSizeValid &&
        scriptHashValid;
      const actual = walk.bytes;
      this.quota.chargeRecovered(
        Math.max(actual, manifest.reservedBytes),
        manifest.requestId,
      );
      if (!consistent) {
        this.blockedReason ??= 'ownership-incomplete';
      }
      this.entries.set(dirent.name, {
        kind: 'recovered',
        key: dirent.name,
        directory,
        operationId: manifest.operationId,
        requestId: manifest.requestId,
        reason: consistent ? 'recovered-prepared' : 'ownership-incomplete',
      });
    }
  }

  private async walkDirectory(directory: string): Promise<{
    bytes: number;
    names: Set<string>;
    files: Map<string, { size: number }>;
    symlink: boolean;
  }> {
    const names = new Set<string>();
    const files = new Map<string, { size: number }>();
    let bytes = 0;
    let symlink = false;
    let entries;
    try {
      entries = await readdir(directory);
    } catch {
      return { bytes: 0, names, files, symlink: true };
    }
    for (const name of entries.sort()) {
      names.add(name);
      const absolute = join(directory, name);
      let stat;
      try {
        stat = await lstat(absolute);
      } catch {
        symlink = true;
        continue;
      }
      if (stat.isSymbolicLink()) {
        symlink = true;
        continue;
      }
      if (!stat.isFile()) {
        symlink = true;
        continue;
      }
      bytes += stat.size;
      files.set(name, { size: stat.size });
    }
    return { bytes, names, files, symlink };
  }

  private async readManifest(directory: string): Promise<{
    manifest: ShellManifest | null;
    identity: FileIdentity | null;
    reason: string;
  }> {
    const absolute = join(directory, SHELL_STORE_MANIFEST_FILE);
    let stat;
    try {
      stat = await lstat(absolute);
    } catch (error) {
      return {
        manifest: null,
        identity: null,
        reason:
          (error as NodeJS.ErrnoException).code === 'ENOENT'
            ? 'manifest-missing'
            : 'manifest-unreadable',
      };
    }
    if (stat.isSymbolicLink() || !stat.isFile()) {
      return { manifest: null, identity: null, reason: 'manifest-not-a-file' };
    }
    if (stat.size > SHELL_STORE_MANIFEST_MAX_BYTES) {
      return {
        manifest: null,
        identity: identityOf(stat),
        reason: 'manifest-oversized',
      };
    }
    let raw;
    let handle;
    try {
      handle = await open(
        absolute,
        constants.O_RDONLY | (constants.O_NOFOLLOW ?? 0),
      );
      const buffer = Buffer.alloc(SHELL_STORE_MANIFEST_MAX_BYTES + 1);
      const { bytesRead } = await handle.read(buffer, 0, buffer.length, 0);
      if (bytesRead > SHELL_STORE_MANIFEST_MAX_BYTES) {
        return {
          manifest: null,
          identity: identityOf(stat),
          reason: 'manifest-oversized',
        };
      }
      raw = JSON.parse(buffer.subarray(0, bytesRead).toString('utf8'));
    } catch {
      return {
        manifest: null,
        identity: identityOf(stat),
        reason: 'manifest-corrupt',
      };
    } finally {
      await handle?.close().catch(() => undefined);
    }
    const manifest = parseManifest(raw);
    return manifest === null
      ? {
          manifest: null,
          identity: identityOf(stat),
          reason: 'manifest-invalid',
        }
      : { manifest, identity: identityOf(stat), reason: 'manifest-valid' };
  }

  private async verifyRoot(): Promise<boolean> {
    try {
      const stat = await lstat(this.root);
      return (
        stat.isDirectory() &&
        !stat.isSymbolicLink() &&
        sameIdentity(this.rootIdentity, identityOf(stat))
      );
    } catch {
      return false;
    }
  }

  private release(entry: LiveEntry): void {
    if (!entry.released) {
      this.quota.release(entry.reservation);
      entry.released = true;
    }
    this.entries.delete(entry.key);
  }

  private async doPrepare(entry: LiveEntry): Promise<ShellStoreResult<void>> {
    if (!(await this.verifyRoot())) {
      return failure(
        'INTERNAL',
        'artifact',
        'the shell store root identity changed',
      );
    }
    let directoryStat;
    try {
      await mkdir(entry.directory, { mode: 0o700 });
      entry.createdDirectory = true;
      directoryStat = await lstat(entry.directory);
    } catch (error) {
      if ((error as NodeJS.ErrnoException).code !== 'EEXIST') {
        return failure(
          'INTERNAL',
          'artifact',
          error instanceof Error
            ? error.message
            : 'shell directory creation failed',
        );
      }
      try {
        directoryStat = await lstat(entry.directory);
      } catch {
        return failure(
          'INTERNAL',
          'artifact',
          'the shell store directory disappeared',
        );
      }
    }
    if (directoryStat.isSymbolicLink() || !directoryStat.isDirectory()) {
      return failure(
        'REQUEST_CONFLICT',
        'artifact',
        'the shell directory is not owned',
      );
    }
    const identity = identityOf(directoryStat);
    entry.identity = identity;
    const manifest = manifestTemplate(
      {
        owner: entry.owner,
        operationId: entry.operationId,
        requestId: entry.requestId,
        script: entry.script,
      },
      entry.key,
      identity,
    );
    const body = `${JSON.stringify(manifest)}\n`;
    if (Buffer.byteLength(body, 'utf8') > SHELL_STORE_METADATA_RESERVE_BYTES) {
      return failure(
        'ARGUMENT_INVALID',
        'artifact',
        'the shell manifest exceeds its reserved metadata bound',
      );
    }
    let names: string[];
    try {
      names = (await readdir(entry.directory)).sort();
    } catch (error) {
      return failure(
        'INTERNAL',
        'artifact',
        error instanceof Error ? error.message : 'shell directory unreadable',
      );
    }
    if (names.includes(SHELL_STORE_MANIFEST_FILE)) {
      const read = await this.readManifest(entry.directory);
      if (
        read.manifest === null ||
        !sameOwner(read.manifest.owner, entry.owner) ||
        read.manifest.operationId !== entry.operationId ||
        read.manifest.requestId !== entry.requestId ||
        read.manifest.directory !== entry.key ||
        read.manifest.script.file !== manifest.script.file ||
        read.manifest.script.bytes !== entry.script.bytes ||
        read.manifest.script.sha256 !== entry.script.sha256 ||
        read.manifest.script.extension !== entry.script.extension ||
        read.manifest.reservedBytes !== entry.reservation.bytes ||
        read.manifest.metadataReserveBytes !==
          SHELL_STORE_METADATA_RESERVE_BYTES ||
        !sameIdentity(read.manifest.directoryIdentity, identity)
      ) {
        return failure(
          'REQUEST_CONFLICT',
          'artifact',
          'the shell manifest already names different content',
        );
      }
      entry.manifestIdentity = read.identity;
      return this.adoptScript(entry);
    }
    if (names.length > 0) {
      return failure(
        'REQUEST_CONFLICT',
        'artifact',
        'the shell directory already contains an unexpected file',
      );
    }
    let handle: FileHandle;
    try {
      handle = await open(
        join(entry.directory, SHELL_STORE_MANIFEST_FILE),
        'wx',
        0o600,
      );
      entry.manifestHandle = handle;
    } catch (error) {
      return failure(
        'INTERNAL',
        'artifact',
        error instanceof Error
          ? error.message
          : 'shell manifest creation failed',
      );
    }
    let manifestIdentity: FileIdentity;
    try {
      manifestIdentity = identityOf(await handle.stat());
    } catch (error) {
      entry.manifestIdentity = null;
      await this.closeManifestHandle(entry);
      return failure(
        'INTERNAL',
        'artifact',
        error instanceof Error
          ? error.message
          : 'shell manifest identity is unknown',
      );
    }
    entry.manifestIdentity = manifestIdentity;
    try {
      await handle.writeFile(body, 'utf8');
      await handle.sync();
    } catch (error) {
      const closed = await this.closeManifestHandle(entry);
      if (closed) await this.removeExactManifest(entry);
      return failure(
        'INTERNAL',
        'artifact',
        error instanceof Error ? error.message : 'shell manifest write failed',
      );
    }
    if (!(await this.closeManifestHandle(entry))) {
      return failure(
        'INTERNAL',
        'artifact',
        'the shell manifest handle could not be closed',
      );
    }
    const published = await lstat(
      join(entry.directory, SHELL_STORE_MANIFEST_FILE),
    ).catch(() => null);
    if (
      published === null ||
      published.isSymbolicLink() ||
      !published.isFile() ||
      !sameIdentity(manifestIdentity, identityOf(published))
    ) {
      return failure(
        'INTERNAL',
        'artifact',
        'the shell manifest identity changed before publication',
      );
    }
    entry.state = 'prepared';
    return success(undefined);
  }

  private async closeManifestHandle(entry: LiveEntry): Promise<boolean> {
    if (entry.manifestHandle === null) return true;
    if (entry.manifestClose !== null) return entry.manifestClose;
    const handle = entry.manifestHandle;
    const tracked = handle
      .close()
      .then(
        () => true,
        () => false,
      )
      .then((closed) => {
        entry.manifestClose = null;
        if (closed && entry.manifestHandle === handle)
          entry.manifestHandle = null;
        return closed;
      });
    entry.manifestClose = tracked;
    return tracked;
  }

  private async removeExactManifest(entry: LiveEntry): Promise<boolean> {
    if (entry.manifestIdentity === null) return false;
    const absolute = join(entry.directory, SHELL_STORE_MANIFEST_FILE);
    const current = await lstat(absolute).catch(() => null);
    if (
      current === null ||
      current.isSymbolicLink() ||
      !current.isFile() ||
      !sameIdentity(entry.manifestIdentity, identityOf(current))
    ) {
      return false;
    }
    try {
      await unlink(absolute);
      entry.manifestRemoved = true;
      entry.manifestIdentity = null;
      return true;
    } catch {
      return false;
    }
  }

  private async adoptScript(entry: LiveEntry): Promise<ShellStoreResult<void>> {
    try {
      const names = await readdir(entry.directory);
      if (names.some((name) => name !== SHELL_STORE_MANIFEST_FILE))
        return this.verifyScript(entry);
      entry.state = 'prepared';
      return success(undefined);
    } catch (error) {
      return failure(
        'INTERNAL',
        'artifact',
        error instanceof Error ? error.message : 'shell directory unreadable',
      );
    }
  }

  private async verifyScript(
    entry: LiveEntry,
  ): Promise<ShellStoreResult<void>> {
    const file = scriptFile(entry.operationId, entry.script.extension);
    let names: string[];
    try {
      names = await readdir(entry.directory);
    } catch (error) {
      return failure(
        'INTERNAL',
        'artifact',
        error instanceof Error ? error.message : 'shell directory unreadable',
      );
    }
    if (
      names.some((name) => name !== SHELL_STORE_MANIFEST_FILE && name !== file)
    ) {
      return failure(
        'REQUEST_CONFLICT',
        'artifact',
        'the shell directory contains an unexpected entry',
      );
    }
    const absolute = join(entry.directory, file);
    let stat;
    try {
      stat = await lstat(absolute);
    } catch {
      return failure(
        'REQUEST_CONFLICT',
        'artifact',
        'the shell directory contains an unexpected entry',
      );
    }
    if (
      stat.isSymbolicLink() ||
      !stat.isFile() ||
      stat.size !== entry.script.bytes
    ) {
      return failure(
        'REQUEST_CONFLICT',
        'artifact',
        'the retained shell script differs',
      );
    }
    const observed = await hashFile(absolute, entry.script.bytes);
    if (
      observed === null ||
      observed.bytes !== entry.script.bytes ||
      observed.sha256 !== entry.script.sha256
    ) {
      return failure(
        'REQUEST_CONFLICT',
        'artifact',
        'the retained shell script differs',
      );
    }
    entry.state = 'prepared';
    return success(undefined);
  }

  private async doCleanup(
    entry: LiveEntry,
    proof: ShellStoreProof,
  ): Promise<ShellStoreCleanupOutcome> {
    const problem = proofProblem(proof);
    if (problem !== null) return { complete: false, pending: [problem] };
    if (entry.state === 'cleaned' || entry.state === 'rolled-back') {
      return { complete: true, pending: [] };
    }
    if (!(await this.closeManifestHandle(entry))) {
      return { complete: false, pending: ['manifest-close-failed'] };
    }
    if (entry.identity === null && !entry.createdDirectory) {
      // reserve has no filesystem effect and prepare created nothing; any path
      // at this location is foreign and is never touched. The reservation can
      // be released without assuming deletion authority.
      this.release(entry);
      entry.state = 'cleaned';
      entry.cleanupJob = null;
      return { complete: true, pending: [] };
    }
    if (!(await this.verifyRoot())) {
      return { complete: false, pending: ['root-identity-changed'] };
    }
    const directoryStat = await lstat(entry.directory).catch(
      (error: NodeJS.ErrnoException) => {
        if (error.code === 'ENOENT') return null;
        throw error;
      },
    );
    if (directoryStat === null) {
      this.release(entry);
      entry.state = 'cleaned';
      entry.cleanupJob = null;
      return { complete: true, pending: [] };
    }
    if (directoryStat.isSymbolicLink() || !directoryStat.isDirectory()) {
      return { complete: false, pending: ['directory-not-owned'] };
    }
    if (entry.identity === null) {
      return { complete: false, pending: ['directory-identity-unknown'] };
    }
    if (!sameIdentity(entry.identity, identityOf(directoryStat))) {
      return { complete: false, pending: ['directory-identity-changed'] };
    }
    let names;
    try {
      names = (await readdir(entry.directory)).sort();
    } catch {
      return { complete: false, pending: ['directory-unreadable'] };
    }
    const expectedScript = scriptFile(
      entry.operationId,
      entry.script.extension,
    );
    let scriptPresent = false;
    const pending: string[] = [];
    for (const name of names) {
      const absolute = join(entry.directory, name);
      let stat;
      try {
        stat = await lstat(absolute);
      } catch {
        pending.push(`unreadable:${name}`);
        continue;
      }
      if (stat.isSymbolicLink()) {
        pending.push(`symlink:${name}`);
        continue;
      }
      if (name === expectedScript) {
        scriptPresent = true;
        continue;
      }
      if (name !== SHELL_STORE_MANIFEST_FILE)
        pending.push(`unexpected:${name}`);
    }
    if (scriptPresent) pending.push('script-present');
    if (proof.scriptAbsent !== true) pending.push('script-absent-unproved');
    if (pending.length > 0) return { complete: false, pending };
    if (names.length === 0) {
      if (!entry.createdDirectory && !entry.manifestRemoved) {
        return { complete: false, pending: ['directory-not-owned'] };
      }
      if (entry.createdDirectory) {
        try {
          await rmdir(entry.directory);
        } catch (error) {
          if ((error as NodeJS.ErrnoException).code !== 'ENOENT') {
            return { complete: false, pending: ['directory-remove-failed'] };
          }
        }
      }
      this.release(entry);
      entry.state = 'cleaned';
      entry.cleanupJob = null;
      return { complete: true, pending: [] };
    }
    const ownedManifest = entry.manifestIdentity;
    if (ownedManifest === null) {
      return { complete: false, pending: ['manifest-identity-unknown'] };
    }
    const manifestPath = join(entry.directory, SHELL_STORE_MANIFEST_FILE);
    const manifestStat = await lstat(manifestPath).catch(() => null);
    if (
      manifestStat === null ||
      manifestStat.isSymbolicLink() ||
      !manifestStat.isFile()
    ) {
      return { complete: false, pending: ['manifest-not-a-file'] };
    }
    if (!sameIdentity(ownedManifest, identityOf(manifestStat))) {
      return { complete: false, pending: ['manifest-identity-changed'] };
    }
    const read = await this.readManifest(entry.directory);
    if (read.manifest === null)
      return { complete: false, pending: [read.reason] };
    const manifest = read.manifest;
    if (
      !sameOwner(manifest.owner, entry.owner) ||
      manifest.operationId !== entry.operationId ||
      manifest.requestId !== entry.requestId ||
      manifest.directory !== entry.key ||
      manifest.script.file !== expectedScript ||
      manifest.script.bytes !== entry.script.bytes ||
      manifest.script.sha256 !== entry.script.sha256 ||
      manifest.script.extension !== entry.script.extension ||
      manifest.reservedBytes !== entry.reservation.bytes ||
      !sameIdentity(manifest.directoryIdentity, entry.identity)
    ) {
      return { complete: false, pending: ['manifest-changed'] };
    }
    const recheck = await lstat(manifestPath).catch(() => null);
    if (
      recheck === null ||
      recheck.isSymbolicLink() ||
      !recheck.isFile() ||
      !sameIdentity(ownedManifest, identityOf(recheck))
    ) {
      return { complete: false, pending: ['manifest-identity-changed'] };
    }
    try {
      await unlink(manifestPath);
      entry.manifestRemoved = true;
      entry.manifestIdentity = null;
    } catch (error) {
      if ((error as NodeJS.ErrnoException).code !== 'ENOENT') {
        return { complete: false, pending: ['manifest-remove-failed'] };
      }
    }
    if (entry.createdDirectory) {
      try {
        await rmdir(entry.directory);
      } catch (error) {
        const code = (error as NodeJS.ErrnoException).code;
        if (code !== 'ENOENT') {
          return {
            complete: false,
            pending: [
              code === 'ENOTEMPTY' || code === 'EEXIST'
                ? 'directory-not-empty'
                : 'directory-remove-failed',
            ],
          };
        }
      }
    }
    this.release(entry);
    entry.state = 'cleaned';
    entry.cleanupJob = null;
    return { complete: true, pending: [] };
  }

  /** @internal Lease callbacks. */
  async prepareEntry(entry: LiveEntry): Promise<ShellStoreResult<void>> {
    if (
      entry.closing ||
      entry.state === 'cleaned' ||
      entry.state === 'rolled-back'
    ) {
      return failure(
        'OPERATION_TERMINAL',
        'artifact',
        'the shell lease is fenced',
      );
    }
    if (entry.state === 'prepared') return success(undefined);
    if (entry.preparePromise === null) {
      entry.state = 'preparing';
      entry.preparePromise = this.doPrepare(entry).then(
        (result) => {
          if (!result.ok) {
            entry.state = 'prepare-failed';
            entry.preparePromise = null;
          } else {
            entry.state = 'prepared';
          }
          return result;
        },
        (error: unknown) => {
          entry.state = 'prepare-failed';
          entry.preparePromise = null;
          return failure(
            'INTERNAL',
            'artifact',
            error instanceof Error ? error.message : 'shell prepare failed',
          );
        },
      );
    }
    return entry.preparePromise;
  }

  rollbackEntry(entry: LiveEntry): ShellStoreResult<void> {
    if (entry.state === 'rolled-back') return success(undefined);
    if (entry.state !== 'reserved' || entry.preparePromise !== null) {
      return failure(
        'OPERATION_TERMINAL',
        'artifact',
        'rollback is legal only before prepare',
      );
    }
    entry.state = 'rolled-back';
    this.release(entry);
    return success(undefined);
  }

  async cleanupEntry(
    entry: LiveEntry,
    proof: ShellStoreProof,
  ): Promise<ShellStoreCleanupOutcome> {
    const problem = proofProblem(proof);
    if (problem !== null) return { complete: false, pending: [problem] };
    if (entry.state === 'cleaned') return { complete: true, pending: [] };
    entry.closing = true;
    if (entry.preparePromise !== null) {
      await entry.preparePromise.catch(() => undefined);
    }
    if (entry.cleanupJob === null) {
      entry.state = 'cleanup-pending';
      entry.cleanupJob = this.doCleanup(entry, proof).then(
        (result) => {
          if (!result.complete) entry.cleanupJob = null;
          return result;
        },
        () => {
          entry.cleanupJob = null;
          return { complete: false, pending: ['io-error'] };
        },
      );
    }
    return entry.cleanupJob;
  }
}

class DurableShellLeaseHandle implements DurableShellLease {
  constructor(
    private readonly store: DurableShellStore,
    private readonly entry: LiveEntry,
  ) {}

  get directory(): string {
    return this.entry.directory;
  }

  prepare(): Promise<ShellStoreResult<void>> {
    return this.store.prepareEntry(this.entry);
  }

  rollbackUnsubmitted(): ShellStoreResult<void> {
    return this.store.rollbackEntry(this.entry);
  }

  cleanup(proof: ShellStoreProof): Promise<ShellStoreCleanupOutcome> {
    return this.store.cleanupEntry(this.entry, proof);
  }
}
