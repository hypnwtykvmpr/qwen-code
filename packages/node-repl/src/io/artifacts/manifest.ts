/**
 * @license
 * SPDX-License-Identifier: Apache-2.0
 */

/**
 * Versioned artifact manifests: strict parsing, bounded reads, atomic writes.
 *
 * A reader that does not understand `schemaVersion` refuses to guess, and a
 * manifest is never treated as a completeness claim: `state` is.
 */

import { open, rename, rm } from 'node:fs/promises';
import { join } from 'node:path';

import type { ArtifactManifest, ArtifactState } from '../types.js';
import { isArtifactOrigin, isExactU64, isIso8601 } from '../validation.js';

export const MANIFEST_SCHEMA_VERSION = 1;
export const MANIFEST_MAX_BYTES = 65_536;

const ARTIFACT_STATES: ReadonlySet<string> = new Set<ArtifactState>([
  'complete',
  'partial',
  'uncertain',
  'released',
  'expired',
]);

export class ManifestError extends Error {
  constructor(
    message: string,
    readonly reason:
      | 'missing'
      | 'corrupt'
      | 'unsupported-version'
      | 'oversized'
      | 'foreign',
  ) {
    super(message);
    this.name = 'ManifestError';
  }
}

function isPlainObject(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}

function isOpaqueString(value: unknown): value is string {
  return typeof value === 'string' && value.length > 0;
}

const ARTIFACT_ID = /^[0-9a-f]{32}$/;
const SHA256_HEX = /^[0-9a-f]{64}$/;

function isArtifactId(value: unknown): value is string {
  return typeof value === 'string' && ARTIFACT_ID.test(value);
}

function parseDigest(
  value: unknown,
): { algorithm: 'sha-256'; hex: string } | null {
  if (value === null) {
    return null;
  }
  if (!isPlainObject(value)) {
    throw new ManifestError('digest is not an object', 'corrupt');
  }
  if (
    value['algorithm'] !== 'sha-256' ||
    typeof value['hex'] !== 'string' ||
    !SHA256_HEX.test(value['hex'])
  ) {
    throw new ManifestError(
      'digest is not a canonical sha-256 record',
      'corrupt',
    );
  }
  return { algorithm: 'sha-256', hex: value['hex'] };
}

function parseCleanup(value: unknown): ArtifactManifest['cleanup'] {
  if (!isPlainObject(value)) {
    throw new ManifestError('cleanup is not an object', 'corrupt');
  }
  const scope = value['scope'];
  if (
    scope !== null &&
    scope !== 'job' &&
    scope !== 'cgroup' &&
    scope !== 'process-group'
  ) {
    throw new ManifestError('cleanup scope is not canonical', 'corrupt');
  }
  if (typeof value['complete'] !== 'boolean') {
    throw new ManifestError('cleanup completeness is not boolean', 'corrupt');
  }
  return { scope, complete: value['complete'] };
}

function parseRetryTimestamp(field: string, value: unknown): number | null {
  if (value === null) {
    return null;
  }
  if (!isExactU64(value)) {
    throw new ManifestError(`${field} is not a retry timestamp`, 'corrupt');
  }
  return value;
}

export function parseManifest(raw: unknown): ArtifactManifest {
  if (!isPlainObject(raw)) {
    throw new ManifestError('manifest is not an object', 'corrupt');
  }
  const schemaVersion = raw['schemaVersion'];
  if (schemaVersion !== MANIFEST_SCHEMA_VERSION) {
    throw new ManifestError(
      `unsupported manifest schema version ${String(schemaVersion)}`,
      'unsupported-version',
    );
  }
  if (
    !isArtifactId(raw['artifactId']) ||
    !isOpaqueString(raw['installationId']) ||
    !isOpaqueString(raw['hostId'])
  ) {
    throw new ManifestError('manifest identity is incomplete', 'corrupt');
  }
  if (!isPlainObject(raw['producer'])) {
    throw new ManifestError('producer is not an object', 'corrupt');
  }
  const producer = raw['producer'];
  if (
    !isOpaqueString(producer['brokerInstance']) ||
    !(
      producer['workerIncarnation'] === null ||
      isOpaqueString(producer['workerIncarnation'])
    ) ||
    (producer['backend'] !== 'node-reference' &&
      producer['backend'] !== 'rust') ||
    !isOpaqueString(producer['version'])
  ) {
    throw new ManifestError('producer identity is incomplete', 'corrupt');
  }
  if (!isArtifactOrigin(raw['origin'])) {
    throw new ManifestError(
      'origin is not a canonical capture origin',
      'corrupt',
    );
  }
  if (!isPlainObject(raw['data'])) {
    throw new ManifestError('data locator is not an object', 'corrupt');
  }
  const data = raw['data'];
  const artifactId = raw['artifactId'];
  if (!isOpaqueString(data['file']) || !isExactU64(data['reservedBytes'])) {
    throw new ManifestError('data locator is invalid', 'corrupt');
  }
  if (data['file'] !== `${artifactId}.bin`) {
    throw new ManifestError(
      'data locator is not the artifact-owned data file name',
      'corrupt',
    );
  }
  if (
    !isPlainObject(raw['byteRange']) ||
    raw['byteRange']['start'] !== 0 ||
    !isExactU64(raw['byteRange']['end']) ||
    raw['byteRange']['end'] > data['reservedBytes']
  ) {
    throw new ManifestError(
      'byte range is not a reserved byte-zero prefix',
      'corrupt',
    );
  }
  const state = raw['state'];
  if (typeof state !== 'string' || !ARTIFACT_STATES.has(state)) {
    throw new ManifestError('state is not canonical', 'corrupt');
  }
  if (!isOpaqueString(raw['mediaType']) || !isIso8601(raw['createdAt'])) {
    throw new ManifestError(
      'media type or creation time is invalid',
      'corrupt',
    );
  }
  const retentionDeadline = parseRetryTimestamp(
    'retentionDeadline',
    raw['retentionDeadline'],
  );
  const expiresAt = raw['expiresAt'];
  if (
    (expiresAt !== null && !isIso8601(expiresAt)) ||
    (retentionDeadline === null) !== (expiresAt === null)
  ) {
    throw new ManifestError(
      'expiry projection does not agree with its retention deadline',
      'corrupt',
    );
  }
  const releasedAt = raw['releasedAt'];
  if (releasedAt !== null && !isIso8601(releasedAt)) {
    throw new ManifestError('release time is invalid', 'corrupt');
  }
  const partialFile = raw['partialFile'];
  if (
    partialFile !== null &&
    (!isOpaqueString(partialFile) || partialFile !== `${artifactId}.partial`)
  ) {
    throw new ManifestError(
      'partial locator is not the artifact-owned partial file name',
      'corrupt',
    );
  }
  return {
    schemaVersion: MANIFEST_SCHEMA_VERSION,
    artifactId: raw['artifactId'],
    installationId: raw['installationId'],
    hostId: raw['hostId'],
    producer: {
      brokerInstance: producer['brokerInstance'],
      workerIncarnation: producer['workerIncarnation'],
      backend: producer['backend'],
      version: producer['version'],
    },
    origin: raw['origin'],
    byteRange: { start: 0, end: raw['byteRange']['end'] },
    state: state as ArtifactState,
    digest: parseDigest(raw['digest']),
    mediaType: raw['mediaType'],
    createdAt: raw['createdAt'],
    operationTerminalAt: parseRetryTimestamp(
      'operationTerminalAt',
      raw['operationTerminalAt'],
    ),
    finalizedAt: parseRetryTimestamp('finalizedAt', raw['finalizedAt']),
    reconciledAt: parseRetryTimestamp('reconciledAt', raw['reconciledAt']),
    retentionDeadline,
    expiresAt,
    releasedAt,
    cleanup: parseCleanup(raw['cleanup']),
    data: { file: data['file'], reservedBytes: data['reservedBytes'] },
    partialFile,
  };
}

export type RetainClose = (retry: () => Promise<void>) => void;

/**
 * Reads and parses one manifest through a single opened handle.
 *
 * The size limit is enforced from the handle's own stat and the read itself is
 * length-limited, so a file replaced or grown between a directory listing and
 * this call cannot cause an unbounded read. A failed close is handed to the
 * caller's retention seam, matching the atomic writer.
 */
export async function readManifestFile(
  path: string,
  retainClose: RetainClose,
): Promise<ArtifactManifest> {
  let handle;
  try {
    handle = await open(path, 'r');
  } catch (error) {
    if ((error as NodeJS.ErrnoException).code === 'ENOENT') {
      throw new ManifestError('manifest file is missing', 'missing');
    }
    throw new ManifestError('manifest file could not be opened', 'corrupt');
  }
  let outcome:
    | { readonly ok: true; readonly value: ArtifactManifest }
    | { readonly ok: false; readonly error: unknown };
  try {
    const info = await handle.stat();
    if (!info.isFile()) {
      throw new ManifestError('manifest path is not a file', 'corrupt');
    }
    // Read at most one byte beyond the bound regardless of the stat result, so
    // a file that grows after the stat is detected instead of parsing a valid
    // old prefix. Trailing bytes within the bound fail JSON parsing as corrupt.
    const buffer = Buffer.alloc(MANIFEST_MAX_BYTES + 1);
    let offset = 0;
    while (offset < buffer.length) {
      const { bytesRead } = await handle.read(
        buffer,
        offset,
        buffer.length - offset,
        offset,
      );
      if (bytesRead === 0) {
        break;
      }
      offset += bytesRead;
    }
    if (offset > MANIFEST_MAX_BYTES) {
      throw new ManifestError(
        'manifest file exceeds the bounded size',
        'oversized',
      );
    }
    const text = buffer.subarray(0, offset).toString('utf8');
    let parsed: unknown;
    try {
      parsed = JSON.parse(text);
    } catch {
      throw new ManifestError('manifest file is not valid JSON', 'corrupt');
    }
    outcome = { ok: true, value: parseManifest(parsed) };
  } catch (error) {
    outcome = { ok: false, error };
  }
  // The close outcome never replaces the body's outcome: a corrupt read still
  // reports corrupt and retains the failed close for retry. Only a body that
  // succeeded surfaces the close failure as its own result.
  try {
    await handle.close();
  } catch (closeError) {
    retainClose(() => handle.close());
    if (outcome.ok) throw closeError;
  }
  if (!outcome.ok) throw outcome.error;
  return outcome.value;
}

export async function writeManifestAtomic(
  path: string,
  manifest: ArtifactManifest,
  retainClose: (retry: () => Promise<void>) => void,
): Promise<void> {
  const temporary = `${path}.tmp`;
  const body = `${JSON.stringify(manifest)}\n`;
  const handle = await open(temporary, 'w');
  let failure: unknown = null;
  try {
    await handle.writeFile(body, 'utf8');
    await handle.sync();
  } catch (error) {
    failure = error;
  }
  // Same rule as the reader: the body's failure stays primary, the failed close
  // is retained for retry, and only a clean body reports the close failure.
  try {
    await handle.close();
  } catch (closeError) {
    retainClose(() => handle.close());
    if (failure === null) failure = closeError;
  }
  if (failure !== null) throw failure;
  try {
    await rename(temporary, path);
  } catch (error) {
    // Do not leave an unreferenced temp copy behind when the atomic rename is
    // refused; the write itself is still reported as failed to the caller.
    await rm(temporary, { force: true }).catch(() => {});
    throw error;
  }
}

export async function removeManifest(path: string): Promise<boolean> {
  try {
    await rm(path, { force: false });
    return true;
  } catch (error) {
    return (error as NodeJS.ErrnoException).code === 'ENOENT';
  }
}

export function manifestPathIn(
  directory: string,
  manifestFile: string,
): string {
  return join(directory, manifestFile);
}
