#!/usr/bin/env node
/**
 * @license
 * SPDX-License-Identifier: Apache-2.0
 */

/**
 * Provisions the native ownership artifacts into the shipped package layout.
 *
 * The build is pinned and offline: the Cargo manifest, lockfile and toolchain file
 * decide exactly what is compiled, and an ordinary tool call never downloads or
 * compiles native code. Output layout:
 *
 *   dist/native/<platform>-<arch>/native-io.manifest.json
 *   dist/native/<platform>-<arch>/ownership-<generation>.node
 *   dist/native/<platform>-<arch>/<worker stem>-<generation><worker suffix>
 *
 * `--dev-worker` provisions the owned development fixture as the paired worker.
 * `--test-fixtures` also publishes that fixture as a separate test program,
 * never as the worker:
 *
 *   dist/native/<platform>-<arch>/fixtures/fixtures.manifest.json
 *   dist/native/<platform>-<arch>/fixtures/node-repl-io-worker-fixture-<digest><suffix>
 *
 * The product worker advertises its compiled byte transports in the manifest.
 *
 * Running brokers hold the worker executable and the loaded addon open.
 * Windows refuses to overwrite or delete either, and on Unix a broker spawns
 * its worker by path long after it resolved it. Provisioning therefore never
 * writes over a published file. Each addon/worker pair is published under a
 * generation id derived from both digests, staged and verified in a fresh
 * sibling directory, and becomes current through one rename of the manifest,
 * so a reader sees either the old pair or the new pair, never a mix. Older
 * generations are deleted once nothing has them loaded; a generation still in
 * use stays on disk until a later run. Concurrent provisioners serialize on a
 * lock file that records its owner, and a lock is recovered only when its owner
 * provably no longer exists.
 */

import { execFileSync } from 'node:child_process';
import { createHash, randomBytes } from 'node:crypto';
import {
  chmodSync,
  closeSync,
  copyFileSync,
  existsSync,
  linkSync,
  mkdirSync,
  mkdtempSync,
  openSync,
  readdirSync,
  readFileSync,
  realpathSync,
  renameSync,
  rmSync,
  unlinkSync,
  writeFileSync,
  writeSync,
} from 'node:fs';
import path from 'node:path';
import { fileURLToPath } from 'node:url';

const here = path.dirname(fileURLToPath(import.meta.url));
const packageRoot = path.resolve(here, '..');

export const MANIFEST_NAME = 'native-io.manifest.json';
export const LOCK_NAME = '.provision.lock';
export const FIXTURES_DIRECTORY = 'fixtures';
export const FIXTURES_MANIFEST_NAME = 'fixtures.manifest.json';
const STAGING_PREFIX = '.staging-';
const ADDON_STEM = 'ownership';
const WORKER_STEM = 'node-repl-io-worker';
const GENERATION = /-([0-9a-f]{16})$/;
const IN_USE = new Set(['EBUSY', 'EPERM', 'EACCES']);

/**
 * The artifacts each target produces, and the set of targets this script may
 * provision. A Linux or macOS bundle is a development and qualification
 * artifact: the loader's `QUALIFIED_TARGETS` gate still refuses it until host
 * evidence exists, and provisioning one opens nothing.
 */
const ARTIFACTS = {
  win32: {
    addonSource: 'ownership_bootstrap.dll',
    workerName: 'node-repl-io-worker.exe',
    runtime: { msvc: 'dynamic' },
  },
  linux: {
    addonSource: 'libownership_bootstrap.so',
    workerName: 'node-repl-io-worker',
    runtime: { libc: 'glibc-2.35' },
  },
  darwin: {
    addonSource: 'libownership_bootstrap.dylib',
    workerName: 'node-repl-io-worker',
    runtime: { libc: 'libSystem' },
  },
};
const PROVISIONABLE_TARGETS = new Set(['win32', 'linux', 'darwin']);

export function sha256(file) {
  return createHash('sha256').update(readFileSync(file)).digest('hex');
}

function errorCode(error) {
  return error && typeof error === 'object' ? error.code : undefined;
}

function sleepSync(milliseconds) {
  Atomics.wait(new Int32Array(new SharedArrayBuffer(4)), 0, 0, milliseconds);
}

/** One id for the pair, so the addon and worker of a generation share it. */
export function generationId(addonSha256, workerSha256) {
  return createHash('sha256')
    .update(`${addonSha256}\n${workerSha256}`)
    .digest('hex')
    .slice(0, 16);
}

/** `node-repl-io-worker.exe` + generation -> `node-repl-io-worker-<gen>.exe`. */
export function versionedName(baseName, generation) {
  const extension = path.extname(baseName);
  return `${baseName.slice(0, baseName.length - extension.length)}-${generation}${extension}`;
}

function readJson(file) {
  try {
    return JSON.parse(readFileSync(file, 'utf8'));
  } catch {
    return null;
  }
}

/**
 * Earliest possible start time of a live process, or null when it cannot be
 * determined. Windows asks the process object (`Get-Process`), not WMI/CIM;
 * Unix reads `ps` elapsed time, whose whole seconds are rounded down, so one
 * second is added to keep the result a lower bound.
 */
function processStartTime(pid) {
  if (process.platform !== 'win32') {
    try {
      const text = execFileSync('ps', ['-o', 'etime=', '-p', String(pid)], {
        encoding: 'utf8',
        stdio: ['ignore', 'pipe', 'ignore'],
        timeout: 15_000,
      }).trim();
      const match = /^(?:(\d+)-)?(?:(\d+):)?(\d+):(\d+)$/.exec(text);
      if (match === null) {
        return null;
      }
      const [days, hours, minutes, seconds] = match
        .slice(1)
        .map((part) => Number(part ?? 0));
      const elapsed = ((days * 24 + hours) * 60 + minutes) * 60 + seconds;
      return Date.now() - (elapsed + 1) * 1000;
    } catch {
      return null;
    }
  }
  try {
    const text = execFileSync(
      'powershell.exe',
      [
        '-NoProfile',
        '-NonInteractive',
        '-Command',
        `(Get-Process -Id ${Number(pid)} -ErrorAction Stop).StartTime.ToUniversalTime().ToString('o')`,
      ],
      {
        encoding: 'utf8',
        windowsHide: true,
        stdio: ['ignore', 'pipe', 'ignore'],
        timeout: 15_000,
      },
    ).trim();
    const time = Date.parse(text);
    return Number.isFinite(time) ? time : null;
  } catch {
    return null;
  }
}

/**
 * True only when the recorded owner provably no longer exists: its pid is gone,
 * or the process now holding that pid started after the lock was created and so
 * cannot be the process that created it. Anything uncertain counts as alive.
 */
export function ownerProvablyGone(owner, startTimeOf = processStartTime) {
  if (
    !owner ||
    !Number.isSafeInteger(owner.pid) ||
    owner.pid <= 0 ||
    typeof owner.createdAt !== 'number'
  ) {
    return false;
  }
  if (owner.pid === process.pid) {
    return false;
  }
  try {
    process.kill(owner.pid, 0);
  } catch (error) {
    if (errorCode(error) === 'ESRCH') {
      return true;
    }
    if (errorCode(error) !== 'EPERM') {
      return false;
    }
  }
  const started = startTimeOf(owner.pid);
  return started !== null && started > owner.createdAt;
}

/**
 * Takes the per-target provisioning lock, waiting while another live
 * provisioner holds it. The lock file is published by hard-linking a fully
 * written temporary file, so it never exists half-written. A stale lock is
 * removed only by the single waiter that wins an exclusive breaker file named
 * after that exact lock instance, and only after re-reading the lock and finding
 * the same instance; a live owner's lock is never deleted. Returns `release`.
 */
export function acquireProvisionLock(directory, options = {}) {
  const timeoutMs = options.timeoutMs ?? 30 * 60_000;
  const pollMs = options.pollMs ?? 250;
  const recheckMs = options.recheckMs ?? 2000;
  const isGone = options.ownerProvablyGone ?? ownerProvablyGone;
  const onWait = options.onWait ?? (() => {});
  mkdirSync(directory, { recursive: true });
  const lockPath = path.join(directory, LOCK_NAME);
  const nonce = randomBytes(8).toString('hex');
  const record = {
    pid: process.pid,
    startedAt: Math.round(Date.now() - process.uptime() * 1000),
    createdAt: Date.now(),
    nonce,
  };
  const draft = `${lockPath}.${nonce}.tmp`;
  writeFileSync(draft, `${JSON.stringify(record)}\n`);
  const deadline = Date.now() + timeoutMs;
  let announced = false;
  let checked = { nonce: undefined, at: 0 };
  try {
    for (;;) {
      try {
        linkSync(draft, lockPath);
        break;
      } catch (error) {
        if (errorCode(error) !== 'EEXIST') {
          throw error;
        }
      }
      const holder = readJson(lockPath);
      // Proving an owner gone can cost a process query, so a holder already
      // found alive is re-examined only every `recheckMs`.
      if (
        holder !== null &&
        (holder.nonce !== checked.nonce || Date.now() - checked.at >= recheckMs)
      ) {
        checked = { nonce: holder.nonce, at: Date.now() };
        if (isGone(holder)) {
          breakStaleLock(lockPath, holder);
          continue;
        }
      }
      if (Date.now() >= deadline) {
        throw new Error(
          `provisioning lock ${lockPath} is still held after ${timeoutMs} ms ` +
            `by ${JSON.stringify(holder)}; it is removed automatically only once its owner has exited.`,
        );
      }
      if (!announced) {
        announced = true;
        onWait(holder);
      }
      sleepSync(pollMs);
    }
  } finally {
    rmSync(draft, { force: true });
  }
  let released = false;
  return function release() {
    if (released) {
      return;
    }
    released = true;
    const current = readJson(lockPath);
    if (current !== null && current.nonce === nonce) {
      unlinkSync(lockPath);
    }
  };
}

function breakStaleLock(lockPath, holder) {
  if (typeof holder.nonce !== 'string' || !/^[0-9a-f]+$/.test(holder.nonce)) {
    return;
  }
  const breaker = `${lockPath}.break-${holder.nonce}`;
  let descriptor;
  try {
    descriptor = openSync(breaker, 'wx');
  } catch (error) {
    if (errorCode(error) === 'EEXIST') {
      return;
    }
    throw error;
  }
  try {
    writeSync(descriptor, `${JSON.stringify({ pid: process.pid })}\n`);
    closeSync(descriptor);
    descriptor = undefined;
    const current = readJson(lockPath);
    if (current !== null && current.nonce === holder.nonce) {
      unlinkSync(lockPath);
    }
  } finally {
    if (descriptor !== undefined) {
      closeSync(descriptor);
    }
    rmSync(breaker, { force: true });
  }
}

function renameWithRetry(source, destination) {
  for (let attempt = 0; ; attempt += 1) {
    try {
      renameSync(source, destination);
      return;
    } catch (error) {
      if (!IN_USE.has(errorCode(error)) || attempt >= 50) {
        throw error;
      }
      sleepSync(100);
    }
  }
}

/** Moves a staged artifact to its content-addressed name, never overwriting. */
function placeArtifact(staged, destination, digest) {
  if (existsSync(destination)) {
    if (sha256(destination) === digest) {
      return;
    }
    try {
      unlinkSync(destination);
    } catch (error) {
      throw new Error(
        `cannot replace corrupt ${destination}: ${errorCode(error) ?? error}`,
      );
    }
  }
  renameSync(staged, destination);
  if (sha256(destination) !== digest) {
    throw new Error(
      `published artifact does not match its source: ${destination}`,
    );
  }
}

function artifactGroup(name, workerSuffix) {
  const isAddon = name.startsWith(ADDON_STEM) && name.endsWith('.node');
  const isWorker =
    name.startsWith(WORKER_STEM) &&
    (workerSuffix === '' || name.endsWith(workerSuffix));
  if (!isAddon && !isWorker) {
    return null;
  }
  const stem = name.slice(0, name.length - path.extname(name).length);
  const match = GENERATION.exec(stem);
  return { isAddon, generation: match ? match[1] : 'unversioned' };
}

/**
 * Whether any process maps `file` as a loaded library or running executable:
 * true, false, or null when that cannot be determined. Unix lets a mapped file
 * be deleted, so this is asked before every Unix delete. Linux reads the maps
 * of the processes this user may read; macOS asks `lsof`.
 */
export function mappedByAnyProcess(file) {
  if (process.platform === 'linux') {
    const real = realpathSync(file);
    for (const entry of readdirSync('/proc')) {
      if (!/^\d+$/.test(entry)) {
        continue;
      }
      let maps;
      try {
        maps = readFileSync(`/proc/${entry}/maps`, 'utf8');
      } catch {
        continue;
      }
      if (maps.split('\n').some((line) => line.endsWith(` ${real}`))) {
        return true;
      }
    }
    return false;
  }
  if (process.platform === 'darwin') {
    try {
      const pids = execFileSync('lsof', ['-w', '-t', '--', file], {
        encoding: 'utf8',
        stdio: ['ignore', 'pipe', 'pipe'],
        timeout: 30_000,
      });
      return pids.trim() !== '';
    } catch (error) {
      // lsof exits 1 with no output when no process has the file open.
      return error?.status === 1 &&
        String(error.stdout ?? '').trim() === '' &&
        String(error.stderr ?? '').trim() === ''
        ? false
        : null;
    }
  }
  return null;
}

/**
 * Deletes artifacts that no kept generation references. A generation's addon
 * goes first, and while any process has it loaded the whole generation (worker
 * included) stays for a later run. On Windows the refused delete is the proof
 * of use; elsewhere `isMapped` is asked first and anything but a clear false
 * keeps the file.
 */
export function retireGenerations(
  directory,
  keep,
  workerSuffix,
  isMapped = process.platform === 'win32' ? () => false : mappedByAnyProcess,
) {
  const groups = new Map();
  for (const entry of readdirSync(directory, { withFileTypes: true })) {
    if (!entry.isFile() || keep.has(entry.name)) {
      continue;
    }
    const group = artifactGroup(entry.name, workerSuffix);
    if (group === null) {
      continue;
    }
    const members = groups.get(group.generation) ?? { addons: [], workers: [] };
    (group.isAddon ? members.addons : members.workers).push(entry.name);
    groups.set(group.generation, members);
  }
  const deleted = [];
  const retained = [];
  for (const { addons, workers } of groups.values()) {
    let inUse = false;
    for (const name of [...addons, ...workers]) {
      if (inUse) {
        retained.push(name);
        continue;
      }
      if (isMapped(path.join(directory, name)) !== false) {
        retained.push(name);
        inUse = addons.includes(name);
        continue;
      }
      try {
        unlinkSync(path.join(directory, name));
        deleted.push(name);
      } catch (error) {
        if (!IN_USE.has(errorCode(error))) {
          throw error;
        }
        retained.push(name);
        inUse = addons.includes(name);
      }
    }
  }
  return { deleted, retained };
}

/** Under the lock, any staging directory left behind belongs to a dead run. */
function removeStaleStaging(directory) {
  for (const entry of readdirSync(directory, { withFileTypes: true })) {
    if (entry.isDirectory() && entry.name.startsWith(STAGING_PREFIX)) {
      rmSync(path.join(directory, entry.name), {
        recursive: true,
        force: true,
      });
    }
  }
}

/**
 * Publishes one addon/worker pair into `outputDirectory` and makes it current.
 * `describe({ addon, worker })` returns the manifest body for the staged file
 * names and digests. The caller must hold the provisioning lock.
 */
export function publishGeneration({
  outputDirectory,
  addonSource,
  workerSource,
  describe,
  verifyExtra = () => {},
  isMapped,
}) {
  mkdirSync(outputDirectory, { recursive: true });
  const manifestPath = path.join(outputDirectory, MANIFEST_NAME);
  const previous = readJson(manifestPath);
  removeStaleStaging(outputDirectory);

  const addonDigest = sha256(addonSource);
  const workerDigest = sha256(workerSource);
  const generation = generationId(addonDigest, workerDigest);
  const addonName = versionedName(`${ADDON_STEM}.node`, generation);
  const workerName = versionedName(path.basename(workerSource), generation);
  const workerSuffix = path.extname(path.basename(workerSource));

  const staging = mkdtempSync(path.join(outputDirectory, STAGING_PREFIX));
  try {
    const stagedAddon = path.join(staging, addonName);
    const stagedWorker = path.join(staging, workerName);
    copyFileSync(addonSource, stagedAddon);
    copyFileSync(workerSource, stagedWorker);
    if (process.platform !== 'win32') {
      chmodSync(stagedWorker, 0o755);
    }
    if (
      sha256(stagedAddon) !== addonDigest ||
      sha256(stagedWorker) !== workerDigest
    ) {
      throw new Error('staged artifacts do not match their sources');
    }
    const manifest = describe({
      addon: { file: addonName, sha256: addonDigest },
      worker: { file: workerName, sha256: workerDigest },
    });
    const text = `${JSON.stringify(manifest, null, 2)}\n`;
    const stagedManifest = path.join(staging, MANIFEST_NAME);
    writeFileSync(stagedManifest, text);
    if (readFileSync(stagedManifest, 'utf8') !== text) {
      throw new Error('staged manifest does not match what was written');
    }
    verifyExtra(manifest);

    placeArtifact(
      stagedAddon,
      path.join(outputDirectory, addonName),
      addonDigest,
    );
    placeArtifact(
      stagedWorker,
      path.join(outputDirectory, workerName),
      workerDigest,
    );
    // The single step that changes what a reader resolves.
    renameWithRetry(stagedManifest, manifestPath);

    const written = readJson(manifestPath);
    if (
      written === null ||
      written.addon?.file !== addonName ||
      written.worker?.file !== workerName ||
      sha256(path.join(outputDirectory, addonName)) !== written.addon.sha256 ||
      sha256(path.join(outputDirectory, workerName)) !== written.worker.sha256
    ) {
      throw new Error(
        'provisioned artifacts do not match the written manifest',
      );
    }
  } finally {
    rmSync(staging, { recursive: true, force: true });
  }

  // The generation that was current until now stays one more run, so a reader
  // that read the old manifest just before the swap can still load its pair.
  const keep = new Set([addonName, workerName]);
  for (const field of ['addon', 'worker']) {
    const file = previous?.[field]?.file;
    if (typeof file === 'string') {
      keep.add(file);
    }
  }
  const retirement = retireGenerations(
    outputDirectory,
    keep,
    workerSuffix,
    ...(isMapped === undefined ? [] : [isMapped]),
  );
  return {
    manifestPath,
    generation,
    addonPath: path.join(outputDirectory, addonName),
    workerPath: path.join(outputDirectory, workerName),
    ...retirement,
  };
}

/**
 * Publishes the worker fixture as a separate test program under
 * `<outputDirectory>/fixtures/`, never as the paired worker. The rules match
 * the pair: a content-addressed name, a staged and verified copy, one manifest
 * rename, and an older copy kept for one run and then retired only once nothing
 * runs it. The caller must hold the provisioning lock.
 */
export function publishFixture({
  outputDirectory,
  source,
  target,
  arch,
  isMapped,
}) {
  const directory = path.join(outputDirectory, FIXTURES_DIRECTORY);
  mkdirSync(directory, { recursive: true });
  const manifestPath = path.join(directory, FIXTURES_MANIFEST_NAME);
  const previous = readJson(manifestPath);
  removeStaleStaging(directory);

  const digest = sha256(source);
  const name = versionedName(path.basename(source), digest.slice(0, 16));
  const staging = mkdtempSync(path.join(directory, STAGING_PREFIX));
  try {
    const staged = path.join(staging, name);
    copyFileSync(source, staged);
    if (process.platform !== 'win32') {
      chmodSync(staged, 0o755);
    }
    if (sha256(staged) !== digest) {
      throw new Error('staged fixture does not match its source');
    }
    const stagedManifest = path.join(staging, FIXTURES_MANIFEST_NAME);
    const text = `${JSON.stringify(
      { target, arch, workerFixture: { file: name, sha256: digest } },
      null,
      2,
    )}\n`;
    writeFileSync(stagedManifest, text);
    placeArtifact(staged, path.join(directory, name), digest);
    renameWithRetry(stagedManifest, manifestPath);
    const written = readJson(manifestPath);
    if (
      written?.workerFixture?.file !== name ||
      sha256(path.join(directory, name)) !== written.workerFixture.sha256
    ) {
      throw new Error('published fixture does not match its manifest');
    }
  } finally {
    rmSync(staging, { recursive: true, force: true });
  }

  const keep = new Set([name]);
  const previousFile = previous?.workerFixture?.file;
  if (typeof previousFile === 'string') {
    keep.add(previousFile);
  }
  const retirement = retireGenerations(
    directory,
    keep,
    path.extname(name),
    ...(isMapped === undefined ? [] : [isMapped]),
  );
  return {
    manifestPath,
    fixturePath: path.join(directory, name),
    ...retirement,
  };
}

function cargo(args, cwd) {
  execFileSync(process.env.CARGO ?? 'cargo', args, {
    cwd,
    stdio: 'inherit',
    env: { ...process.env },
  });
}

/**
 * The runtime assets `build.mjs` copies into `dist/runtime`. The block is
 * omitted when they are not present (a direct provisioning run without a
 * build), because an absent block means the loader does not verify them.
 */
function runtimeAssets() {
  const directory = path.join(packageRoot, 'dist', 'runtime');
  if (!existsSync(directory)) {
    return undefined;
  }
  const files = readdirSync(directory, { withFileTypes: true })
    .filter((entry) => entry.isFile())
    .map((entry) => entry.name)
    .sort();
  if (files.length === 0) {
    return undefined;
  }
  return files.map((name) => ({
    file: `runtime/${name}`,
    sha256: sha256(path.join(directory, name)),
  }));
}

function main() {
  const nativeRoot = path.join(packageRoot, 'native-io');
  const fixtureRoot = path.join(nativeRoot, 'crates', 'worker-fixture');
  const platform = process.platform;
  const arch = process.arch;
  const outputDirectory = path.join(
    packageRoot,
    'dist',
    'native',
    `${platform}-${arch}`,
  );
  const devWorker = process.argv.includes('--dev-worker');
  const testFixtures = process.argv.includes('--test-fixtures');
  const fixtureName = `node-repl-io-worker-fixture${platform === 'win32' ? '.exe' : ''}`;
  // The fixture crate is outside the product workspace; it is built only when
  // a development worker or a test fixture is requested.
  const buildFixture = () => {
    cargo(
      [
        'build',
        '--release',
        '--offline',
        '--locked',
        '--manifest-path',
        path.join(fixtureRoot, 'Cargo.toml'),
      ],
      nativeRoot,
    );
    const built = path.join(fixtureRoot, 'target', 'release', fixtureName);
    if (!existsSync(built)) {
      throw new Error(`development fixture was not produced at ${built}`);
    }
    return built;
  };

  const artifacts = ARTIFACTS[platform];
  if (!PROVISIONABLE_TARGETS.has(platform) || artifacts === undefined) {
    console.error(
      `provision-native-io: no qualified ownership bootstrap for ${platform}-${arch}`,
    );
    process.exit(1);
  }
  if (arch !== 'x64' && arch !== 'arm64') {
    console.error(`provision-native-io: unsupported architecture ${arch}`);
    process.exit(1);
  }
  // The Linux manifest names a glibc runtime; a musl host would make it false.
  if (
    platform === 'linux' &&
    process.report.getReport().header.glibcVersionRuntime === undefined
  ) {
    console.error('provision-native-io: Linux provisioning requires glibc');
    process.exit(1);
  }

  const release = acquireProvisionLock(outputDirectory, {
    onWait: (holder) =>
      console.log(
        `provision-native-io: waiting for the provisioning lock held by ${JSON.stringify(holder)}`,
      ),
  });
  try {
    cargo(
      [
        'build',
        '--release',
        '--offline',
        '--locked',
        '-p',
        'node-repl-ownership-bootstrap',
        '-p',
        'node-repl-ownership-worker',
      ],
      nativeRoot,
    );
    const addonSource = path.join(
      nativeRoot,
      'target',
      'release',
      artifacts.addonSource,
    );
    if (!existsSync(addonSource)) {
      throw new Error(`addon was not produced at ${addonSource}`);
    }

    let workerSource = path.join(
      nativeRoot,
      'target',
      'release',
      artifacts.workerName,
    );
    let workerKind = 'native-worker';
    if (!existsSync(workerSource)) {
      throw new Error(`product worker was not produced at ${workerSource}`);
    }
    const fixtureSource = devWorker || testFixtures ? buildFixture() : null;
    if (devWorker) {
      workerSource = fixtureSource;
      workerKind = 'development-fixture';
    }

    const versionLine = readFileSync(
      path.join(nativeRoot, 'Cargo.toml'),
      'utf8',
    ).match(/^version = "(.+)"$/m);
    const buildVersion = versionLine ? versionLine[1] : '0.0.0';
    const protocolVersion = (() => {
      const source = readFileSync(
        path.join(
          nativeRoot,
          'crates',
          'ownership-core',
          'src',
          'handshake.rs',
        ),
        'utf8',
      );
      const major = source.match(/PROTOCOL_MAJOR: u32 = (\d+)/);
      return major ? `${major[1]}.0` : '1.0';
    })();
    const assets = runtimeAssets();

    const published = publishGeneration({
      outputDirectory,
      addonSource,
      workerSource,
      describe: ({ addon, worker }) => ({
        target: platform,
        arch,
        nodeApiFloor: 8,
        buildVersion,
        protocolVersion,
        addon,
        worker: {
          ...worker,
          kind: workerKind,
          bytePaths:
            workerKind === 'native-worker' ? ['rust', 'node-reference'] : [],
          endpointIdentity: workerKind === 'native-worker',
          nativePipes: workerKind === 'native-worker',
          // Structured command files are a Windows claim: the resolver refuses
          // `cmd-file` on every other target, so the manifest must not advertise it.
          ...(platform === 'win32' && workerKind === 'native-worker'
            ? { rawCommandLine: true }
            : {}),
          // Terminal protocol v1 is served by each native worker that actually
          // contains a terminal surface: the ConPTY path in the Windows worker and the
          // POSIX PTY path of the Unix body on Linux and macOS (unix_frames.rs
          // TERMINAL_SERVED). Omitting the field keeps an artifact without terminal
          // support loading exactly as before.
          ...((platform === 'win32' ||
            platform === 'linux' ||
            platform === 'darwin') &&
          workerKind === 'native-worker'
            ? { terminalProtocol: 1 }
            : {}),
          // Native pipelines are served by every native worker: the Unix body
          // advertises `pipelines` in its hello (unix_frames.rs:1230) and serves
          // `spawn-pipeline` (unix_body.rs:758), and the Windows worker declares its
          // pipeline lanes in its own hello (main.rs:1418).
          ...(workerKind === 'native-worker' ? { pipeline: true } : {}),
          // Stage deadlines and consumer relay are served by every native worker:
          // the Windows pipeline service sets both flags on its reserve
          // acknowledgement (pipeline_service.rs:769, :776), and the Unix body
          // negotiates both (unix_frames.rs reserve_ack), enforces each stage's
          // immutable cap and relays every edge itself
          // (ownership-core/src/unix/pipeline_relay.rs).
          ...(workerKind === 'native-worker'
            ? { pipelineStageDeadlines: 1, pipelineConsumerRelay: 1 }
            : {}),
          // One-way named pipes are served by every native worker. The Windows
          // pipeline service publishes the tagged fifo form with its direction
          // (pipe_service.rs:1208-1243 listen, :2104-2128 acknowledgement) and its
          // hello declares `oneWayPipes` (main.rs:1297). The Unix body adopts the
          // ownership-core FIFO adapter (ownership-core/src/unix/fifo.rs FifoEndpoint)
          // and its hello declares `oneWayPipes` (unix_frames.rs:1227). The manifest
          // provisions the adapter; an adopted hello may only narrow it.
          ...(workerKind === 'native-worker' ? { oneWayPipes: true } : {}),
        },
        runtime: artifacts.runtime,
        ...(assets === undefined ? {} : { runtimeAssets: assets }),
      }),
      // A runtime asset that changed under the run must not be published.
      verifyExtra: (manifest) => {
        for (const asset of manifest.runtimeAssets ?? []) {
          const assetPath = path.join(packageRoot, 'dist', asset.file);
          if (!existsSync(assetPath) || sha256(assetPath) !== asset.sha256) {
            throw new Error(
              `runtime asset does not match the written manifest: ${asset.file}`,
            );
          }
        }
      },
    });

    console.log(
      `provision-native-io: provisioned ${platform}-${arch} into ${outputDirectory}`,
    );
    console.log(`provision-native-io: worker kind ${workerKind}`);
    console.log(`provision-native-io: generation ${published.generation}`);
    if (testFixtures) {
      const fixture = publishFixture({
        outputDirectory,
        source: fixtureSource,
        target: platform,
        arch,
      });
      console.log(`provision-native-io: test fixture ${fixture.fixturePath}`);
      published.retained.push(...fixture.retained);
    }
    if (published.retained.length > 0) {
      console.log(
        `provision-native-io: still in use, kept for a later run: ${published.retained.join(', ')}`,
      );
    }
  } finally {
    release();
  }
}

function invokedDirectly() {
  if (process.argv[1] === undefined) {
    return false;
  }
  const invoked = path.resolve(process.argv[1]);
  const self = fileURLToPath(import.meta.url);
  return process.platform === 'win32'
    ? invoked.toLowerCase() === self.toLowerCase()
    : invoked === self;
}

if (invokedDirectly()) {
  main();
}
