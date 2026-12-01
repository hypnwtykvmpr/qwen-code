/**
 * @license
 * SPDX-License-Identifier: Apache-2.0
 */

/**
 * Resolution of the provisioned native ownership artifacts.
 *
 * This module only inspects the shipped package layout. It never downloads,
 * compiles or installs anything, and a missing, malformed or mismatched artifact
 * is a capability result rather than a thrown error: the legacy REPL keeps
 * working when the native ownership path is unavailable.
 */

import { createHash } from 'node:crypto';
import {
  closeSync,
  existsSync,
  fstatSync,
  openSync,
  readFileSync,
  readSync,
  realpathSync,
} from 'node:fs';
import path from 'node:path';
import { fileURLToPath } from 'node:url';

export interface NativeOwnershipManifest {
  target: string;
  arch: string;
  nodeApiFloor: number;
  buildVersion: string;
  protocolVersion: string;
  addon: { file: string; sha256: string };
  worker: {
    file: string;
    sha256: string;
    kind: string;
    bytePaths?: Array<'rust' | 'node-reference'>;
    endpointIdentity?: boolean;
    nativePipes?: boolean;
    oneWayPipes?: boolean;
    rawCommandLine?: boolean;
    pipeline?: boolean;
    pipelineStageDeadlines?: 1;
    pipelineConsumerRelay?: 1;
    terminalProtocol?: 1;
  };
  /**
   * The platform runtime the artifacts were built against. Windows names the
   * MSVC runtime mode; the Unix targets name a libc identity. Exactly one
   * block is validated, chosen by the selected target.
   */
  runtime: { msvc?: string; libc?: string };
  /**
   * Optional digests for the runtime assets shipped beside the native pair
   * (`dist/runtime/...`). Absent means the manifest does not cover them;
   * present means every listed file must match before the addon is loaded.
   * The block is additive so an artifact without it still loads.
   */
  runtimeAssets?: Array<{ file: string; sha256: string }>;
}

/**
 * `qualified`: the target is release-qualified. `development-unqualified`: an
 * unqualified target admitted only because the bundle came from the explicit
 * development root; it must never be reported as qualified.
 */
export type NativeOwnershipQualification =
  | 'qualified'
  | 'development-unqualified';

export interface NativeOwnershipArtifact {
  root: string;
  addonPath: string;
  workerPath: string;
  manifest: NativeOwnershipManifest;
  qualification: NativeOwnershipQualification;
}

export type NativeOwnershipResolution =
  | { available: true; artifact: NativeOwnershipArtifact }
  | { available: false; reason: string; detail?: string };

export interface NativeOwnershipResolveOptions {
  /**
   * Directory that contains the per-target artifact directories, i.e. the
   * package `dist/native` directory holding `<platform>-<arch>/`. Defaults to
   * `dist/native` next to the compiled module.
   */
  root?: string;
  platform?: NodeJS.Platform;
  arch?: string;
}

const NODE_API_FLOOR = 8;
const MAX_MANIFEST_BYTES = 64 * 1024;
const SUPPORTED_PROTOCOL_MAJOR = 1;
const MAX_RUNTIME_ASSETS = 16;

const MAX_FIELD = {
  target: 16,
  arch: 16,
  buildVersion: 64,
  protocolVersion: 32,
  file: 128,
  kind: 32,
  msvc: 32,
  libc: 32,
} as const;

const SHA256 = /^[0-9a-f]{64}$/;

function defaultRoot(): string {
  // Compiled module lives in dist/io/, provisioned artifacts in dist/native/.
  return path.resolve(fileURLToPath(new URL('..', import.meta.url)), 'native');
}

function artifactRoot(root: string, platform: string, arch: string): string {
  return path.join(root, `${platform}-${arch}`);
}

function sha256(file: string): string {
  return createHash('sha256').update(readFileSync(file)).digest('hex');
}

function boundedString(value: unknown, max: number): value is string {
  return typeof value === 'string' && value.length > 0 && value.length <= max;
}

/**
 * A manifest may name only a single file inside its own directory. Absolute
 * paths, separators and traversal segments are refused before any file is read,
 * so a tampered manifest cannot redirect the load elsewhere.
 */
function containedFileName(value: unknown, extension: string): value is string {
  if (!boundedString(value, MAX_FIELD.file)) {
    return false;
  }
  if (
    value.includes('/') ||
    value.includes('\\') ||
    value.includes('..') ||
    value.includes('\0')
  ) {
    return false;
  }
  if (path.isAbsolute(value) || /^[a-zA-Z]:/.test(value)) {
    return false;
  }
  if (path.basename(value) !== value) {
    return false;
  }
  return value.toLowerCase().endsWith(extension);
}

/**
 * Worker file suffix for a target. A Windows worker is an `.exe`; a Unix worker
 * carries no suffix. Only a qualified target reaches this, so the empty suffix
 * is never applied to an artifact the loader would accept today.
 */
const WORKER_SUFFIX: Readonly<Partial<Record<NodeJS.Platform, string>>> = {
  win32: '.exe',
};

function workerSuffix(platform: string): string {
  return WORKER_SUFFIX[platform as NodeJS.Platform] ?? '';
}

/**
 * The runtime identity a manifest must carry for its target. Windows names the
 * MSVC runtime mode; Unix names a libc identity. This is a schema rule only:
 * no Unix artifact is selectable until its target is qualified below.
 */
function runtimeValid(runtime: unknown, platform: string): boolean {
  if (typeof runtime !== 'object' || runtime === null) {
    return false;
  }
  const block = runtime as { msvc?: unknown; libc?: unknown };
  return platform === 'win32'
    ? boundedString(block.msvc, MAX_FIELD.msvc)
    : boundedString(block.libc, MAX_FIELD.libc);
}

/** Platform-architecture pairs qualified on native hardware. */
const QUALIFIED_TARGET_ARCHES: ReadonlySet<string> = new Set([
  'win32-x64',
  'darwin-arm64',
]);

/** Unqualified pairs admitted from installed or development bundles. */
const UNQUALIFIED_INSTALLED_TARGET_ARCHES: ReadonlySet<string> = new Set([
  'win32-arm64',
  'linux-x64',
]);

/** Unqualified pairs admitted only from the explicit development root. */
const DEVELOPMENT_ROOT_TARGET_ARCHES: ReadonlySet<string> = new Set([
  'darwin-x64',
  'linux-arm64',
]);

function canonicalPath(value: string): string {
  const resolved = path.resolve(value);
  try {
    return realpathSync(resolved);
  } catch {
    return resolved;
  }
}

/**
 * True when `root` is the development root named by
 * `NATIVE_IO_DEVELOPMENT_ROOT`. Only that explicit declaration makes a root a
 * development root; the default package root and any other explicit root are
 * treated as installed bundles.
 */
function isDevelopmentRoot(root: string): boolean {
  const declared = process.env['NATIVE_IO_DEVELOPMENT_ROOT'];
  if (declared === undefined || declared === '') {
    return false;
  }
  return canonicalPath(declared) === canonicalPath(root);
}

/**
 * A runtime asset is named under `runtime/` and never escapes it: these
 * digests cover files shipped beside the native pair, not arbitrary paths.
 */
function containedRuntimeAsset(value: unknown): value is string {
  if (!boundedString(value, MAX_FIELD.file)) {
    return false;
  }
  const match = /^runtime\/([A-Za-z0-9._-]+)$/.exec(value);
  return match !== null && match[1] !== '.' && match[1] !== '..';
}

/**
 * The declared protocol major when the manifest is otherwise unreadable, so an
 * incompatible protocol is reported as such instead of as a malformed manifest.
 */
function declaredProtocolMajor(manifestPath: string): number | null {
  try {
    const raw = JSON.parse(readFileSync(manifestPath, 'utf8')) as {
      protocolVersion?: unknown;
    };
    return typeof raw.protocolVersion === 'string'
      ? protocolMajor(raw.protocolVersion)
      : null;
  } catch {
    return null;
  }
}

/// Strict dotted-numeric protocol version. Trailing text such as "1garbage" is
/// refused rather than silently parsed as major 1.
export function protocolMajor(version: string): number | null {
  const match = /^(\d+)(?:\.\d+)*$/.exec(version);
  if (match === null) {
    return null;
  }
  const major = Number(match[1]);
  return Number.isSafeInteger(major) ? major : null;
}

/// Reads the manifest with a hard byte bound, so a malformed or substituted file
/// cannot make the loader allocate without limit before JSON parsing.
function readBoundedText(file: string, maxBytes: number): string | null {
  let descriptor: number | undefined;
  try {
    descriptor = openSync(file, 'r');
    const stats = fstatSync(descriptor);
    if (!stats.isFile() || stats.size <= 0 || stats.size > maxBytes) {
      return null;
    }
    const buffer = Buffer.allocUnsafe(stats.size);
    let offset = 0;
    while (offset < stats.size) {
      const read = readSync(
        descriptor,
        buffer,
        offset,
        stats.size - offset,
        offset,
      );
      if (read <= 0) {
        return null;
      }
      offset += read;
    }
    return buffer.toString('utf8');
  } catch {
    return null;
  } finally {
    if (descriptor !== undefined) {
      closeSync(descriptor);
    }
  }
}

function readManifest(
  file: string,
  platform: string,
): NativeOwnershipManifest | null {
  const text = readBoundedText(file, MAX_MANIFEST_BYTES);
  if (text === null) {
    return null;
  }
  let parsed: unknown;
  try {
    parsed = JSON.parse(text);
  } catch {
    return null;
  }
  if (typeof parsed !== 'object' || parsed === null) {
    return null;
  }
  const manifest = parsed as Partial<NativeOwnershipManifest>;
  if (
    !boundedString(manifest.target, MAX_FIELD.target) ||
    !boundedString(manifest.arch, MAX_FIELD.arch) ||
    !boundedString(manifest.buildVersion, MAX_FIELD.buildVersion) ||
    !boundedString(manifest.protocolVersion, MAX_FIELD.protocolVersion) ||
    typeof manifest.nodeApiFloor !== 'number' ||
    !Number.isInteger(manifest.nodeApiFloor) ||
    manifest.nodeApiFloor < 1 ||
    manifest.nodeApiFloor > NODE_API_FLOOR ||
    typeof manifest.addon !== 'object' ||
    manifest.addon === null ||
    !containedFileName(manifest.addon.file, '.node') ||
    !boundedString(manifest.addon.sha256, 64) ||
    !SHA256.test(manifest.addon.sha256) ||
    typeof manifest.worker !== 'object' ||
    manifest.worker === null ||
    !containedFileName(manifest.worker.file, workerSuffix(platform)) ||
    !boundedString(manifest.worker.sha256, 64) ||
    !SHA256.test(manifest.worker.sha256) ||
    !boundedString(manifest.worker.kind, MAX_FIELD.kind) ||
    !runtimeValid(manifest.runtime, platform)
  ) {
    return null;
  }
  if (protocolMajor(manifest.protocolVersion) !== SUPPORTED_PROTOCOL_MAJOR) {
    return null;
  }
  if (
    manifest.runtimeAssets !== undefined &&
    (!Array.isArray(manifest.runtimeAssets) ||
      manifest.runtimeAssets.length === 0 ||
      manifest.runtimeAssets.length > MAX_RUNTIME_ASSETS ||
      manifest.runtimeAssets.some(
        (entry) =>
          typeof entry !== 'object' ||
          entry === null ||
          !containedRuntimeAsset(entry.file) ||
          !boundedString(entry.sha256, 64) ||
          !SHA256.test(entry.sha256),
      ) ||
      new Set(manifest.runtimeAssets.map((entry) => entry.file)).size !==
        manifest.runtimeAssets.length)
  ) {
    return null;
  }
  if (
    manifest.worker.bytePaths !== undefined &&
    (!Array.isArray(manifest.worker.bytePaths) ||
      manifest.worker.bytePaths.length > 2 ||
      manifest.worker.bytePaths.some(
        (value) => value !== 'rust' && value !== 'node-reference',
      ) ||
      new Set(manifest.worker.bytePaths).size !==
        manifest.worker.bytePaths.length)
  )
    return null;
  if (
    manifest.worker.endpointIdentity !== undefined &&
    typeof manifest.worker.endpointIdentity !== 'boolean'
  )
    return null;
  if (
    manifest.worker.nativePipes !== undefined &&
    typeof manifest.worker.nativePipes !== 'boolean'
  )
    return null;
  if (
    manifest.worker.oneWayPipes !== undefined &&
    typeof manifest.worker.oneWayPipes !== 'boolean'
  )
    return null;
  if (
    manifest.worker.rawCommandLine !== undefined &&
    typeof manifest.worker.rawCommandLine !== 'boolean'
  )
    return null;
  if (
    manifest.worker.pipeline !== undefined &&
    typeof manifest.worker.pipeline !== 'boolean'
  )
    return null;
  if (
    manifest.worker.pipelineStageDeadlines !== undefined &&
    manifest.worker.pipelineStageDeadlines !== 1
  )
    return null;
  if (
    manifest.worker.pipelineConsumerRelay !== undefined &&
    manifest.worker.pipelineConsumerRelay !== 1
  )
    return null;
  if (
    manifest.worker.terminalProtocol !== undefined &&
    manifest.worker.terminalProtocol !== 1
  )
    return null;
  return manifest as NativeOwnershipManifest;
}

/**
 * Resolves the addon/worker pair for the executing Node runtime.
 *
 * `process.arch` is the architecture Node itself runs as, including an emulated
 * x64 Node on an arm64 host, so selecting by it matches the executing runtime
 * rather than the host processor.
 */
export function resolveNativeOwnership(
  options: NativeOwnershipResolveOptions = {},
): NativeOwnershipResolution {
  const platform = options.platform ?? process.platform;
  const arch = options.arch ?? process.arch;
  // Resolve once so every returned path is absolute and loadable from any module.
  const root = path.resolve(options.root ?? defaultRoot());
  const pair = `${platform}-${arch}`;
  const qualification: NativeOwnershipQualification | null =
    QUALIFIED_TARGET_ARCHES.has(pair)
      ? 'qualified'
      : UNQUALIFIED_INSTALLED_TARGET_ARCHES.has(pair) ||
          (DEVELOPMENT_ROOT_TARGET_ARCHES.has(pair) && isDevelopmentRoot(root))
        ? 'development-unqualified'
        : null;
  if (qualification === null) {
    return {
      available: false,
      reason: 'unsupported-platform',
      detail: `${platform}-${arch} has no native ownership bootstrap`,
    };
  }
  if (arch !== 'x64' && arch !== 'arm64') {
    return {
      available: false,
      reason: 'unsupported-architecture',
      detail: `${platform}-${arch} has no native ownership bootstrap`,
    };
  }

  const directory = artifactRoot(root, platform, arch);
  const manifestPath = path.join(directory, 'native-io.manifest.json');
  if (!existsSync(manifestPath)) {
    return {
      available: false,
      reason: 'artifact-missing',
      detail: `no manifest at ${manifestPath}`,
    };
  }
  const manifest = readManifest(manifestPath, platform);
  if (manifest === null) {
    const declared = declaredProtocolMajor(manifestPath);
    if (declared !== null && declared !== SUPPORTED_PROTOCOL_MAJOR) {
      return {
        available: false,
        reason: 'protocol-mismatch',
        detail:
          declared + '.x is not protocol ' + SUPPORTED_PROTOCOL_MAJOR + '.x',
      };
    }
    return {
      available: false,
      reason: 'manifest-invalid',
      detail: manifestPath,
    };
  }
  if (manifest.target !== platform || manifest.arch !== arch) {
    return {
      available: false,
      reason: 'artifact-mismatch',
      detail: `requested ${platform}-${arch}, found ${manifest.target}-${manifest.arch}`,
    };
  }

  const addonPath = path.join(directory, manifest.addon.file);
  const workerPath = path.join(directory, manifest.worker.file);
  if (!existsSync(addonPath) || !existsSync(workerPath)) {
    return {
      available: false,
      reason: 'artifact-missing',
      detail: `${addonPath} or ${workerPath}`,
    };
  }
  try {
    if (
      sha256(addonPath) !== manifest.addon.sha256 ||
      sha256(workerPath) !== manifest.worker.sha256
    ) {
      return {
        available: false,
        reason: 'checksum-mismatch',
        detail: directory,
      };
    }
    if (manifest.runtimeAssets !== undefined) {
      // The assets live beside the native root, not inside the target
      // directory: `dist/native/<target>` next to `dist/runtime`.
      const runtimeDirectory = path.resolve(root, '..', 'runtime');
      for (const asset of manifest.runtimeAssets) {
        const assetPath = path.join(
          runtimeDirectory,
          asset.file.slice('runtime/'.length),
        );
        if (!existsSync(assetPath) || sha256(assetPath) !== asset.sha256) {
          return {
            available: false,
            reason: 'checksum-mismatch',
            detail: assetPath,
          };
        }
      }
    }
  } catch (error) {
    return {
      available: false,
      reason: 'artifact-unreadable',
      detail: error instanceof Error ? error.message : String(error),
    };
  }

  return {
    available: true,
    artifact: {
      root: directory,
      addonPath,
      workerPath,
      manifest,
      qualification,
    },
  };
}
