/**
 * @license
 * SPDX-License-Identifier: Apache-2.0
 */

/**
 * Native artifact packaging helpers: checksum manifests, staging, swap and
 * rollback.
 *
 * Every function here operates only on paths the caller passes in. Nothing
 * touches a registration, a running broker or an installed runtime, and nothing
 * downloads or compiles anything.
 *
 * A bundle is the layout an install consumes:
 *
 *   <bundle>/SHA256SUMS
 *   <bundle>/native/<platform>-<arch>/{ownership.node,worker,native-io.manifest.json}
 *   <bundle>/runtime/{kernel.mjs,module-loader.mjs,managed-io.mjs,managed-io-facade.mjs,tree-sitter-javascript.wasm}
 *
 * A staging directory holds up to three trees:
 *
 *   <staging>/current      the installed version
 *   <staging>/.old         the version displaced by the last successful swap
 *   <staging>/.new         the version being staged
 */

import { createHash } from 'node:crypto';
import {
  copyFileSync,
  existsSync,
  mkdirSync,
  readFileSync,
  readdirSync,
  renameSync,
  rmSync,
  statSync,
} from 'node:fs';
import path from 'node:path';

export const SUMS_NAME = 'SHA256SUMS';
export const CURRENT = 'current';
export const NEXT = '.new';
export const OLD = '.old';

/** Hex SHA-256 of one file. */
export function sha256File(file) {
  return createHash('sha256').update(readFileSync(file)).digest('hex');
}

export function sha256Text(text) {
  return createHash('sha256').update(text).digest('hex');
}

function isDirectory(target) {
  try {
    return statSync(target).isDirectory();
  } catch {
    return false;
  }
}

/** Every regular file under `root`, as forward-slash relative paths, sorted. */
export function listFiles(root) {
  const found = [];
  const walk = (directory, prefix) => {
    for (const entry of readdirSync(directory, { withFileTypes: true })) {
      const relative = prefix === '' ? entry.name : `${prefix}/${entry.name}`;
      const absolute = path.join(directory, entry.name);
      if (entry.isDirectory()) {
        walk(absolute, relative);
      } else if (entry.isFile()) {
        found.push({ relative, absolute });
      }
    }
  };
  walk(root, '');
  return found.sort((left, right) => (left.relative < right.relative ? -1 : 1));
}

/**
 * The SHA256SUMS text for a bundle: one `"<hex>  <relative path>"` line per
 * file, sorted by path. The manifest file itself is covered like any other, so a
 * changed capability claim is detected too.
 */
export function buildSums(bundleRoot) {
  if (!isDirectory(bundleRoot)) {
    throw new Error(`not a directory: ${bundleRoot}`);
  }
  const lines = [];
  for (const file of listFiles(bundleRoot)) {
    if (file.relative === SUMS_NAME) {
      continue;
    }
    lines.push(`${sha256File(file.absolute)}  ${file.relative}`);
  }
  return `${lines.join('\n')}\n`;
}

/**
 * Parse SHA256SUMS strictly: `<64 hex><two spaces><relative path>`. A relative
 * path may not be absolute, may not contain `..`, and may not repeat.
 */
export function parseSums(text) {
  const entries = new Map();
  const lines = text.split(/\r?\n/).filter((line) => line.trim() !== '');
  if (lines.length === 0) {
    throw new Error('SHA256SUMS lists no files');
  }
  for (const line of lines) {
    const match = /^([0-9a-f]{64}) {2}(.+)$/.exec(line);
    if (match === null) {
      throw new Error(`malformed SHA256SUMS line: ${line}`);
    }
    const relative = match[2];
    if (
      path.isAbsolute(relative) ||
      relative.includes('\\') ||
      relative.split('/').some((part) => part === '' || part === '..')
    ) {
      throw new Error(`unsafe SHA256SUMS path: ${relative}`);
    }
    if (entries.has(relative)) {
      throw new Error(`duplicate SHA256SUMS entry: ${relative}`);
    }
    entries.set(relative, match[1]);
  }
  return entries;
}

/**
 * Verify every listed file and report anything missing, changed or unlisted.
 * `ok` is false when a listed file is missing or does not match; unlisted files
 * are reported but do not by themselves fail verification of the listed set.
 */
export function verifySums(bundleRoot, text) {
  const entries = parseSums(text);
  const mismatches = [];
  const missing = [];
  for (const [relative, expected] of entries) {
    const absolute = path.join(bundleRoot, relative);
    if (!existsSync(absolute)) {
      missing.push(relative);
      continue;
    }
    const actual = sha256File(absolute);
    if (actual !== expected) {
      mismatches.push({ relative, expected, actual });
    }
  }
  const listed = new Set(entries.keys());
  const unexpected = listFiles(bundleRoot)
    .map((file) => file.relative)
    .filter((relative) => relative !== SUMS_NAME && !listed.has(relative));
  return {
    ok: mismatches.length === 0 && missing.length === 0,
    count: entries.size,
    mismatches,
    missing,
    unexpected,
  };
}

export function sumsTextFor(bundleRoot) {
  return buildSums(bundleRoot);
}

/**
 * Copy `source` into `destination`, byte for byte, preserving the executable bit
 * of every file that has one.
 */
export function copyTree(source, destination) {
  if (!isDirectory(source)) {
    throw new Error(`not a directory: ${source}`);
  }
  rmSync(destination, { recursive: true, force: true });
  mkdirSync(destination, { recursive: true });
  for (const file of listFiles(source)) {
    const target = path.join(destination, file.relative);
    mkdirSync(path.dirname(target), { recursive: true });
    copyFileSync(file.absolute, target);
  }
}

/** Resolve the three staging paths for one staging directory. */
export function stagingPaths(stagingDirectory) {
  const root = path.resolve(stagingDirectory);
  return {
    root,
    current: path.join(root, CURRENT),
    next: path.join(root, NEXT),
    previous: path.join(root, OLD),
  };
}

function requireDirectory(target, what) {
  if (!isDirectory(target)) {
    throw new Error(`${what} is not a directory: ${target}`);
  }
}

function rename(from, to) {
  // A rename is the atomic step on one volume. Anything else is refused rather
  // than silently turning into a copy that cannot be rolled back.
  try {
    renameSync(from, to);
  } catch (error) {
    throw new Error(
      `cannot rename ${from} -> ${to}: ${error instanceof Error ? error.message : String(error)}`,
    );
  }
}

/**
 * Stage `bundle` into `<staging>/.new`, verify SHA256SUMS there, and leave the
 * verified tree in place. The caller decides whether to smoke it and swap.
 */
export function stage({ bundle, stagingDirectory }) {
  const paths = stagingPaths(stagingDirectory);
  mkdirSync(paths.root, { recursive: true });
  requireDirectory(bundle, 'bundle');
  const sumsPath = path.join(bundle, SUMS_NAME);
  if (!existsSync(sumsPath)) {
    throw new Error(`bundle has no ${SUMS_NAME}: ${bundle}`);
  }
  rmSync(paths.next, { recursive: true, force: true });
  copyTree(bundle, paths.next);
  const verification = verifySums(paths.next, readFileSync(sumsPath, 'utf8'));
  return { paths, verification };
}

/**
 * Swap the staged tree in: `current` becomes `.old` and `.new` becomes
 * `current`. `.old` is kept so the swap can be reversed; callers remove it only
 * when they are ready to lose the previous version.
 */
export function swapIn(stagingDirectory) {
  const paths = stagingPaths(stagingDirectory);
  requireDirectory(paths.next, 'staged tree');
  rmSync(paths.previous, { recursive: true, force: true });
  if (existsSync(paths.current)) {
    rename(paths.current, paths.previous);
  }
  rename(paths.next, paths.current);
  return {
    current: paths.current,
    previous: existsSync(paths.previous) ? paths.previous : null,
  };
}

/**
 * Reverse the last swap: `.old` becomes `current` again and the displaced tree
 * is discarded. Refuses when there is no previous version.
 */
export function rollback(stagingDirectory) {
  const paths = stagingPaths(stagingDirectory);
  requireDirectory(paths.previous, 'previous version');
  rmSync(paths.next, { recursive: true, force: true });
  if (existsSync(paths.current)) {
    rename(paths.current, paths.next);
  }
  rename(paths.previous, paths.current);
  rmSync(paths.next, { recursive: true, force: true });
  return { current: paths.current };
}

/** Read the manifest of a staged or installed tree without trusting it. */
export function readManifest(treeRoot) {
  const nativeRoot = path.join(treeRoot, 'native');
  if (!isDirectory(nativeRoot)) {
    throw new Error(`no native directory in ${treeRoot}`);
  }
  const targets = readdirSync(nativeRoot, { withFileTypes: true })
    .filter((entry) => entry.isDirectory())
    .map((entry) => entry.name);
  if (targets.length !== 1) {
    throw new Error(`expected exactly one target directory in ${nativeRoot}`);
  }
  const manifestPath = path.join(
    nativeRoot,
    targets[0],
    'native-io.manifest.json',
  );
  if (!existsSync(manifestPath)) {
    throw new Error(`no manifest at ${manifestPath}`);
  }
  return {
    target: targets[0],
    manifestPath,
    manifest: JSON.parse(readFileSync(manifestPath, 'utf8')),
  };
}

/** Convenience for scripts that only need to know whether a path is a dir. */
export { isDirectory };
