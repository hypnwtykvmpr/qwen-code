/**
 * @license
 * SPDX-License-Identifier: Apache-2.0
 */

/**
 * Managed artifact path construction and containment.
 *
 * Every persisted locator is relative to a runtime-resolved root, and callers
 * never hand an absolute path back into this module. Containment is checked
 * against the target that exists at check time, so an entry already pointing
 * outside the root through a symlink, junction or reparse point is refused.
 *
 * Deletion never trusts the lexical path alone. Before a managed file is
 * removed, the artifact directory itself must still be the directory opened at
 * startup: not a symlink, junction or other reparse point, the same canonical
 * path, and the same filesystem identity (device and file index). Only a direct
 * child entry is unlinked, and a link entry is removed as a link, never
 * followed. The checks run synchronously and the unlink is issued in the same step;
 * no portable API deletes by handle, so a swap by another process inside that
 * window is outside what this check can close.
 */

import { lstatSync, mkdirSync, realpathSync, type BigIntStats } from 'node:fs';
import { rm } from 'node:fs/promises';
import { dirname, isAbsolute, join, relative, resolve, sep } from 'node:path';

export const MANIFEST_SUFFIX = '.manifest.json';
export const ORIGIN_SUFFIX = '.origin.json';
export const TIMING_SUFFIX = '.timing';
export const GAPS_SUFFIX = '.gaps.json';
export const PARTIAL_SUFFIX = '.partial';
export const DATA_SUFFIX = '.bin';

export interface ManagedDirectoryIdentity {
  readonly dev: bigint;
  readonly ino: bigint;
}

export interface ManagedRoot {
  /** Canonical store directory supplied at runtime. */
  readonly root: string;
  /** Canonical directory holding managed artifact data and metadata. */
  readonly directory: string;
  /**
   * Filesystem identity of `directory` when the root was opened. Deletion
   * refuses to run when the directory at that path is no longer this one.
   */
  readonly identity?: ManagedDirectoryIdentity;
}

export interface ArtifactFiles {
  readonly data: string;
  readonly partial: string;
  readonly manifest: string;
  readonly origin: string;
  readonly timing: string;
  readonly gaps: string;
}

/** A managed deletion was refused because the path chain is not verified. */
export class ManagedPathError extends Error {
  readonly code = 'EMANAGEDPATH';
  constructor(message: string) {
    super(message);
    this.name = 'ManagedPathError';
  }
}

function canonical(directory: string): string {
  return realpathSync(resolve(directory));
}

function directoryIdentity(directory: string): ManagedDirectoryIdentity {
  const stats = lstatSync(directory, { bigint: true });
  return { dev: stats.dev, ino: stats.ino };
}

export function openManagedRoot(directory: string): ManagedRoot {
  mkdirSync(directory, { recursive: true });
  const root = canonical(directory);
  const artifactDirectory = join(root, 'artifacts');
  mkdirSync(artifactDirectory, { recursive: true });
  const canonicalDirectory = canonical(artifactDirectory);
  return {
    root,
    directory: canonicalDirectory,
    identity: directoryIdentity(canonicalDirectory),
  };
}

export function artifactFiles(artifactId: string): ArtifactFiles {
  if (!/^[0-9a-f]{32}$/.test(artifactId)) {
    throw new Error('artifact identity is not a managed identifier');
  }
  return {
    data: `${artifactId}${DATA_SUFFIX}`,
    partial: `${artifactId}${PARTIAL_SUFFIX}`,
    manifest: `${artifactId}${MANIFEST_SUFFIX}`,
    origin: `${artifactId}${ORIGIN_SUFFIX}`,
    timing: `${artifactId}${TIMING_SUFFIX}`,
    gaps: `${artifactId}${GAPS_SUFFIX}`,
  };
}

export function isContained(root: ManagedRoot, absolute: string): boolean {
  const rel = relative(root.directory, resolve(absolute));
  return (
    rel.length > 0 &&
    !rel.startsWith(`..${sep}`) &&
    rel !== '..' &&
    !isAbsolute(rel)
  );
}

function samePath(a: string, b: string): boolean {
  return process.platform === 'win32'
    ? a.toLowerCase() === b.toLowerCase()
    : a === b;
}

function errnoCode(error: unknown): string {
  return (error as NodeJS.ErrnoException).code ?? 'unknown';
}

/**
 * Verify that the artifact directory is still the directory opened at startup:
 * a real directory (no symlink, junction or reparse point), whose canonical
 * path is unchanged, so no ancestor was swapped either, and whose device and
 * file index match the recorded identity. Throws ManagedPathError otherwise.
 */
export function verifyManagedDirectory(root: ManagedRoot): void {
  let stats: BigIntStats;
  try {
    stats = lstatSync(root.directory, { bigint: true });
  } catch (error) {
    throw new ManagedPathError(
      `the managed artifact directory cannot be verified (${errnoCode(error)})`,
    );
  }
  if (stats.isSymbolicLink() || !stats.isDirectory()) {
    throw new ManagedPathError(
      'the managed artifact directory is a link or reparse point, not the opened directory',
    );
  }
  if (
    root.identity !== undefined &&
    (stats.dev !== root.identity.dev || stats.ino !== root.identity.ino)
  ) {
    throw new ManagedPathError(
      'the managed artifact directory was replaced since the store opened',
    );
  }
  let resolved: string;
  try {
    resolved = realpathSync(root.directory);
  } catch (error) {
    throw new ManagedPathError(
      `the managed artifact directory cannot be resolved (${errnoCode(error)})`,
    );
  }
  if (!samePath(resolved, root.directory)) {
    throw new ManagedPathError(
      'the managed artifact directory resolves outside the opened store',
    );
  }
}

/**
 * Remove one managed file, a direct child of the verified artifact directory.
 * Returns 'absent' when no entry exists. A link entry is unlinked as a link and
 * never followed; a directory entry is refused. Every refusal throws and
 * deletes nothing, so the caller keeps the charge.
 */
export async function removeManagedFile(
  root: ManagedRoot,
  absolute: string,
): Promise<'removed' | 'absent'> {
  const target = resolve(absolute);
  if (
    !isContained(root, target) ||
    !samePath(dirname(target), root.directory)
  ) {
    throw new ManagedPathError(
      'only a direct child of the managed artifact directory can be deleted',
    );
  }
  verifyManagedDirectory(root);
  let entry: BigIntStats;
  try {
    entry = lstatSync(target, { bigint: true });
  } catch (error) {
    if (errnoCode(error) === 'ENOENT') {
      return 'absent';
    }
    throw error;
  }
  if (entry.isDirectory()) {
    throw new ManagedPathError(
      'a managed file name is occupied by a directory; nothing was deleted',
    );
  }
  // A symbolic link, junction or other reparse point reports as a link from
  // lstat; a non-recursive rm unlinks that entry itself and never its target.
  // The removal is issued in the same synchronous step as the checks above.
  try {
    await rm(target, { force: false, recursive: false });
  } catch (error) {
    if (errnoCode(error) === 'ENOENT') {
      return 'absent';
    }
    throw error;
  }
  return 'removed';
}

/**
 * Resolve a stored relative locator and refuse traversal, absolute inputs and
 * any existing entry whose canonical target leaves the managed directory.
 */
export function managedPath(root: ManagedRoot, relativeName: string): string {
  if (
    relativeName.length === 0 ||
    isAbsolute(relativeName) ||
    relativeName.includes('\0')
  ) {
    throw new Error('managed path must be a non-empty relative locator');
  }
  const resolved = resolve(root.directory, relativeName);
  if (!isContained(root, resolved)) {
    throw new Error('managed path escapes the artifact root');
  }
  try {
    const canonicalTarget = realpathSync(resolved);
    if (!isContained(root, canonicalTarget)) {
      throw new Error('managed path resolves outside the artifact root');
    }
    return canonicalTarget;
  } catch (error) {
    if ((error as NodeJS.ErrnoException).code === 'ENOENT') {
      return resolved;
    }
    throw error;
  }
}
