/**
 * @license
 * SPDX-License-Identifier: Apache-2.0
 */

/**
 * Broker-local drain-control transport.
 *
 * One listener inside the existing broker process, advertised by a private
 * endpoint record under the installation state directory. The transport is a
 * single-request transport into an injected dispatcher. It never starts a
 * second broker, daemon or MCP server, never starts a drain, and never releases
 * drain or operation resources.
 */

import { randomBytes, timingSafeEqual } from 'node:crypto';
import {
  constants as fsConstants,
  existsSync,
  lstatSync,
  promises as fs,
  type Stats,
} from 'node:fs';
import os from 'node:os';
import net from 'node:net';
import path from 'node:path';

import { loadOwnershipBootstrap } from './native-ownership.js';
import type { CallToolResult } from '@modelcontextprotocol/sdk/types.js';

export const DRAIN_CONTROL_DIRECTORY = 'control-v1';
export const DRAIN_CONTROL_RECORD = 'endpoint.json';
export const DRAIN_CONTROL_PROTOCOL_VERSION = 1;
export const DRAIN_CONTROL_MAX_CONNECTIONS = 8;
export const DRAIN_CONTROL_MAX_JOBS = 8;
export const DRAIN_CONTROL_METHODS = [
  'capabilities',
  'io_lookup',
  'drain_begin',
  'drain_status',
  'drain_abort',
  'drain_finish',
  'drain_resume',
] as const;

const MAX_RECORD_BYTES = 4_096;
const MAX_IDENTITY_CHARS = 256;
const MAX_ID_CHARS = 128;
const MAX_UNIX_SOCKET_PATH_BYTES = 100;
const DEFAULT_CLIENT_TIMEOUT_MS = 15_000;
const MIN_CLIENT_TIMEOUT_MS = 1_000;
const MAX_CLIENT_TIMEOUT_MS = 60_000;
const SERVER_READ_TIMEOUT_MS = 10_000;
const SERVER_WRITE_TIMEOUT_MS = 10_000;
const CLOSE_OBSERVE_MS = 250;
const CLIENT_MAX_REQUEST_BYTES = 1_048_576;
const CLIENT_MAX_RESPONSE_BYTES = 8_388_608;

export type DrainControlMethod = (typeof DRAIN_CONTROL_METHODS)[number];

export interface DrainControlRequest {
  readonly id: number | string;
  readonly method: DrainControlMethod;
  readonly params: Readonly<Record<string, unknown>>;
}

/** Resolved discovery record. `endpoint` is the platform-local socket path. */
export interface DrainControlEndpoint {
  readonly v: 1;
  readonly installationId: string;
  readonly brokerInstance: string;
  readonly nonce: string;
  readonly endpoint: string;
  readonly token: string;
}

export interface DrainControlCloseResult {
  readonly complete: boolean;
  /** Retained dispatch labels and/or 'publication' when cleanup is incomplete. */
  readonly pending: readonly string[];
}

export interface DrainControlTransport {
  /** Idempotent; unfinished dispatch jobs stay counted until they settle. */
  close(): Promise<DrainControlCloseResult>;
}

export interface DrainControlTransportOptions {
  /** Absolute broker state directory; the record lives under control-v1/. */
  readonly directory: string;
  readonly installationId: string;
  readonly brokerInstance: string;
  /**
   * Documents that the caller already holds the real admission installation
   * lifetime. It grants nothing and the transport takes no second lock.
   */
  readonly installationLifetimeOwned: true;
  readonly resultMaxBytes: number;
  readonly requestMaxBytes: number;
  readonly dispatch: (request: DrainControlRequest) => Promise<CallToolResult>;
}

/**
 * Local transport failure. Proved means no command reached the dispatcher;
 * uncertain means a sent command may have executed. Neither is a drain
 * decision, and the transport never replays automatically.
 */
export class DrainControlTransportError extends Error {
  constructor(
    message: string,
    readonly certainty: 'proved' | 'uncertain',
    readonly requestId: number | string | null,
    /** Present only when failed startup still owns cleanup. */
    readonly retryCleanup?: () => Promise<void>,
  ) {
    super(message);
    this.name = 'DrainControlTransportError';
  }
}

function isObject(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}

function hasExactKeys(
  value: Record<string, unknown>,
  keys: readonly string[],
): boolean {
  const actual = Object.keys(value).sort();
  const expected = [...keys].sort();
  return (
    actual.length === expected.length &&
    actual.every((key, index) => key === expected[index])
  );
}

function equalSecret(actual: string, expected: string): boolean {
  const left = Buffer.from(actual, 'utf8');
  const right = Buffer.from(expected, 'utf8');
  return left.length === right.length && timingSafeEqual(left, right);
}

function boundedIdentity(value: unknown, label: string): string {
  if (
    typeof value !== 'string' ||
    value.length === 0 ||
    value.length > MAX_IDENTITY_CHARS ||
    value.includes('\0')
  )
    throw new TypeError(`${label} must be a bounded non-empty string.`);
  return value;
}

function isRequestId(value: unknown): value is number | string {
  return (
    (typeof value === 'number' && Number.isFinite(value)) ||
    (typeof value === 'string' &&
      value.length > 0 &&
      value.length <= MAX_ID_CHARS &&
      !value.includes('\0'))
  );
}

function boundedByteCount(value: unknown, label: string, max: number): number {
  if (
    typeof value !== 'number' ||
    !Number.isSafeInteger(value) ||
    value <= 0 ||
    value > max
  )
    throw new TypeError(`${label} must be a bounded positive exact integer.`);
  return value;
}

function boundedClientTimeout(value: unknown): number {
  if (value === undefined) return DEFAULT_CLIENT_TIMEOUT_MS;
  if (
    typeof value !== 'number' ||
    !Number.isSafeInteger(value) ||
    value < MIN_CLIENT_TIMEOUT_MS ||
    value > MAX_CLIENT_TIMEOUT_MS
  )
    throw new TypeError(
      `timeoutMs must be an exact integer from ${MIN_CLIENT_TIMEOUT_MS} through ${MAX_CLIENT_TIMEOUT_MS}.`,
    );
  return value;
}

/**
 * The state directory can exceed the platform sun_path limit (macOS temp
 * directories are long), so the socket lives in a short, owner-only directory
 * outside it. The durable identity stays in the state-directory record.
 *
 * The directory name is unpredictable and created race-free with mkdtemp: a
 * fixed `/tmp/node-repl-io-<uid>` could be squatted by any local user, and a
 * squatter-controlled or foreign-owned directory would either fail every
 * start or worse. One directory per process is enough â€” every socket inside
 * it is owned by the same principal and carries its own nonce.
 */
function controlSocketBase(): string {
  return existsSync('/tmp') ? '/tmp' : os.tmpdir();
}

function privateDirectoryIsValid(directory: string, stats: Stats): boolean {
  return (
    stats.isDirectory() &&
    !stats.isSymbolicLink() &&
    privatePathIsValid(directory, stats.mode, stats.uid)
  );
}

export async function ensureControlSocketDirectory(): Promise<string> {
  if (process.platform === 'win32') {
    const uid = typeof process.getuid === 'function' ? process.getuid() : 0;
    const directory = path.join(controlSocketBase(), `node-repl-io-${uid}`);
    try {
      await fs.mkdir(directory, { recursive: true, mode: 0o700 });
    } catch (error) {
      if ((error as NodeJS.ErrnoException).code !== 'EEXIST') throw error;
    }
    if (!protectWin32Directory(directory))
      throw recordError(
        'Drain control socket directory could not be protected as a private owned directory.',
      );
    const stats = await fs.lstat(directory);
    if (!privateDirectoryIsValid(directory, stats))
      throw recordError(
        'Drain control socket directory is not a private owned directory.',
      );
    return directory;
  }
  // mkdtemp is atomic and 0700: no fixed name exists for another principal to
  // squat, and the race between creation and validation does not exist.
  const directory = await fs.mkdtemp(path.join(controlSocketBase(), 'nrio-'));
  const stats = await fs.lstat(directory);
  if (!privateDirectoryIsValid(directory, stats))
    throw recordError(
      'Drain control socket directory is not a private owned directory.',
    );
  return directory;
}

function expectedEndpointPath(nonce: string, socketRoot: string): string {
  if (process.platform === 'win32')
    return `\\\\.\\pipe\\node-repl-io-control-${nonce}`;
  const socketPath = path.join(socketRoot, `control-${nonce}.sock`);
  const length = Buffer.byteLength(socketPath, 'utf8');
  if (length > MAX_UNIX_SOCKET_PATH_BYTES)
    throw new DrainControlTransportError(
      `The control socket path is ${length} bytes; the platform limit used here is ${MAX_UNIX_SOCKET_PATH_BYTES}.`,
      'proved',
      null,
    );
  return socketPath;
}

function recordPath(directory: string): string {
  return path.join(directory, DRAIN_CONTROL_DIRECTORY, DRAIN_CONTROL_RECORD);
}

function privateModeIsValid(mode: number): boolean {
  return process.platform === 'win32' || (mode & 0o077) === 0;
}

function ownedByProcess(uid: number): boolean {
  return (
    process.platform === 'win32' ||
    typeof process.getuid !== 'function' ||
    uid === process.getuid()
  );
}

/**
 * The win32 owner/DACL writer-policy check behind every private-path decision
 * below: mode bits and uids are meaningless there, so the native bootstrap
 * verifies the owner is the current user and no write-like access leaves the
 * current user and SYSTEM. An unavailable capability refuses, never passes.
 */
function win32PrivatePathIsValid(target: string): boolean {
  const declared = process.env['NATIVE_IO_DEVELOPMENT_ROOT'];
  const loaded = loadOwnershipBootstrap(
    declared === undefined ? {} : { root: declared },
  );
  if (!loaded.available || loaded.bootstrap.verifyPrivatePath === undefined)
    return false;
  return loaded.bootstrap.verifyPrivatePath(target).ok;
}

/**
 * The owned creation counterpart of win32PrivatePathIsValid: a directory this
 * process creates is normalized to the protected same-owner policy in place,
 * so later validation observes a conformant tree. Refuses rather than trusts
 * when the capability is absent or the tree is foreign.
 */
function protectWin32Directory(target: string): boolean {
  const declared = process.env['NATIVE_IO_DEVELOPMENT_ROOT'];
  const loaded = loadOwnershipBootstrap(
    declared === undefined ? {} : { root: declared },
  );
  if (!loaded.available || loaded.bootstrap.secureDirectory === undefined)
    return false;
  return loaded.bootstrap.secureDirectory(target).ok;
}

function privatePathIsValid(
  target: string,
  mode: number,
  uid: number,
): boolean {
  if (process.platform === 'win32') return win32PrivatePathIsValid(target);
  return privateModeIsValid(mode) && ownedByProcess(uid);
}

function recordError(message: string): DrainControlTransportError {
  return new DrainControlTransportError(message, 'proved', null);
}

function validateEndpointShape(value: unknown): DrainControlEndpoint {
  if (!isObject(value))
    throw recordError('Drain control record is not an object.');
  if (
    !hasExactKeys(value, [
      'v',
      'installationId',
      'brokerInstance',
      'nonce',
      'endpoint',
      'token',
    ])
  )
    throw recordError('Drain control record has unknown fields.');
  if (value['v'] !== DRAIN_CONTROL_PROTOCOL_VERSION)
    throw recordError('Drain control record version is unsupported.');
  const installationId = boundedIdentity(
    value['installationId'],
    'installationId',
  );
  const brokerInstance = boundedIdentity(
    value['brokerInstance'],
    'brokerInstance',
  );
  const nonce = value['nonce'];
  if (typeof nonce !== 'string' || !/^[0-9a-f]{32}$/.test(nonce))
    throw recordError('Drain control nonce is invalid.');
  const endpoint = value['endpoint'];
  if (typeof endpoint !== 'string' || endpoint.length === 0)
    throw recordError('Drain control endpoint is invalid.');
  if (process.platform === 'win32') {
    if (endpoint !== `\\\\.\\pipe\\node-repl-io-control-${nonce}`)
      throw recordError('Drain control endpoint path is not the owned pipe.');
  } else {
    if (
      !path.isAbsolute(endpoint) ||
      path.basename(endpoint) !== `control-${nonce}.sock` ||
      Buffer.byteLength(endpoint, 'utf8') > MAX_UNIX_SOCKET_PATH_BYTES
    )
      throw recordError('Drain control endpoint path is not an owned socket.');
    // The parent must match a root grammar this process could have published:
    // the per-instance mkdtemp shape, or (the strict legacy read path, for
    // records written before the unpredictable root existed) the fixed
    // node-repl-io-<uid> shape, each directly under the socket base. Nothing
    // here consults the process-local cache, so a separate client process
    // validates a record it never created.
    const endpointParent = path.dirname(endpoint);
    const endpointParentBase = path.basename(endpointParent);
    const endpointUid =
      typeof process.getuid === 'function' ? process.getuid() : 0;
    const newRootGrammar =
      /^nrio-.{6,}$/.test(endpointParentBase) &&
      path.dirname(endpointParent) === controlSocketBase();
    const legacyRootGrammar =
      endpointParentBase === `node-repl-io-${endpointUid}` &&
      path.dirname(endpointParent) === controlSocketBase();
    if (!newRootGrammar && !legacyRootGrammar)
      throw recordError('Drain control endpoint root is not an owned root.');
    // The directory is the unpredictable per-instance one: validate it by what
    // it is â€” owned by this uid, 0700, never a link â€” not by a fixed name a
    // squatter could predict.
    let parentStats: Stats;
    try {
      parentStats = lstatSync(path.dirname(endpoint));
    } catch {
      throw recordError('Drain control endpoint directory is missing.');
    }
    if (!privateDirectoryIsValid(path.dirname(endpoint), parentStats))
      throw recordError(
        'Drain control endpoint directory is not the owned directory.',
      );
  }
  const token = value['token'];
  if (typeof token !== 'string' || !/^[0-9a-f]{64}$/.test(token))
    throw recordError('Drain control token is invalid.');
  return {
    v: 1,
    installationId,
    brokerInstance,
    nonce,
    endpoint,
    token,
  };
}

function validateRecord(value: unknown): DrainControlEndpoint {
  // Shape, nonce binding, root grammar and directory ownership are validated
  // inside validateEndpointShape; no comparison against a locally constructed
  // path is possible because each process allocates its own socket root.
  return validateEndpointShape(value);
}

interface OwnedPath {
  readonly path: string;
  readonly dev: number | bigint;
  readonly ino: number | bigint;
}

async function inspectControlDirectory(
  directory: string,
  create: boolean,
): Promise<OwnedPath | null> {
  const target = path.join(directory, DRAIN_CONTROL_DIRECTORY);
  let stats: Awaited<ReturnType<typeof fs.lstat>>;
  try {
    stats = await fs.lstat(target);
  } catch (error) {
    if ((error as NodeJS.ErrnoException).code !== 'ENOENT') throw error;
    if (!create) return null;
    try {
      await fs.mkdir(target, { mode: 0o700 });
    } catch (mkdirError) {
      if ((mkdirError as NodeJS.ErrnoException).code !== 'EEXIST') {
        throw mkdirError;
      }
    }
    stats = await fs.lstat(target);
  }
  if (create && process.platform === 'win32' && !protectWin32Directory(target))
    throw recordError(
      'Drain control directory could not be protected as a private owned directory.',
    );
  if (!privateDirectoryIsValid(target, stats))
    throw recordError(
      'Drain control directory is not a private owned directory.',
    );
  return { path: target, dev: stats.dev, ino: stats.ino };
}

type FileHandleType = Awaited<ReturnType<typeof fs.open>>;

interface RawRecord {
  readonly dev: number | bigint;
  readonly ino: number | bigint;
  readonly text: string;
}

interface ReadRecordResult extends RawRecord {
  readonly record: DrainControlEndpoint;
}

async function readFileRaw(
  target: string,
  retain?: Set<FileHandleType>,
): Promise<RawRecord | null> {
  let stats: Awaited<ReturnType<typeof fs.lstat>>;
  try {
    stats = await fs.lstat(target);
  } catch (error) {
    if ((error as NodeJS.ErrnoException).code === 'ENOENT') return null;
    throw error;
  }
  if (
    !stats.isFile() ||
    stats.isSymbolicLink() ||
    stats.nlink !== 1 ||
    stats.size <= 0 ||
    stats.size > MAX_RECORD_BYTES ||
    !privatePathIsValid(target, stats.mode, stats.uid) ||
    (process.platform !== 'win32' && (stats.mode & 0o777) !== 0o600)
  )
    throw recordError(
      'Drain control record is not a private owned regular file.',
    );
  const noFollow = (fsConstants as { O_NOFOLLOW?: number }).O_NOFOLLOW ?? 0;
  let handle: FileHandleType;
  try {
    handle = await fs.open(
      target,
      fsConstants.O_RDONLY | (process.platform === 'win32' ? 0 : noFollow),
    );
  } catch (error) {
    if ((error as NodeJS.ErrnoException).code === 'ELOOP')
      throw recordError('Drain control record is a link.');
    throw error;
  }
  let raw: RawRecord | null = null;
  let failure: unknown;
  try {
    const opened = await handle.stat();
    if (
      !opened.isFile() ||
      opened.nlink !== 1 ||
      opened.dev !== stats.dev ||
      opened.ino !== stats.ino ||
      opened.size !== stats.size ||
      (process.platform !== 'win32' && !privateModeIsValid(opened.mode)) ||
      (process.platform !== 'win32' && (opened.mode & 0o777) !== 0o600) ||
      (process.platform !== 'win32' && !ownedByProcess(opened.uid))
    )
      throw recordError('Drain control record changed while it was opened.');
    // Fixed-size read: a writer that grows the file after the stat checks
    // cannot turn this into an unbounded allocation.
    const buffer = Buffer.allocUnsafe(MAX_RECORD_BYTES + 1);
    const { bytesRead } = await handle.read(buffer, 0, buffer.byteLength, 0);
    if (bytesRead > MAX_RECORD_BYTES)
      throw recordError('Drain control record is too large.');
    raw = {
      dev: opened.dev,
      ino: opened.ino,
      text: buffer.subarray(0, bytesRead).toString('utf8'),
    };
  } catch (error) {
    failure = error;
  }
  try {
    await handle.close();
  } catch (error) {
    // A cleanup read may not lose the handle that still owns the path.
    if (retain !== undefined) retain.add(handle);
    else failure ??= error;
  }
  if (failure !== undefined) throw failure;
  return raw;
}

async function readRecordRaw(
  directory: string,
  retain?: Set<FileHandleType>,
): Promise<RawRecord | null> {
  return readFileRaw(recordPath(directory), retain);
}

async function readRecordStrict(
  directory: string,
  retain?: Set<FileHandleType>,
): Promise<ReadRecordResult | null> {
  const raw = await readRecordRaw(directory, retain);
  if (raw === null) return null;
  let parsed: unknown;
  try {
    parsed = JSON.parse(raw.text);
  } catch {
    throw recordError('Drain control record is not JSON.');
  }
  return {
    record: validateRecord(parsed),
    dev: raw.dev,
    ino: raw.ino,
    text: raw.text,
  };
}

/**
 * Read the current endpoint record without creating or modifying anything.
 * Throws a local TransportError when the record is absent or invalid.
 */
export async function readDrainControlEndpoint(
  directory: string,
): Promise<DrainControlEndpoint> {
  if (!path.isAbsolute(directory))
    throw new TypeError('The state directory must be absolute.');
  if ((await inspectControlDirectory(directory, false)) === null)
    throw recordError('No drain control endpoint is published.');
  const retained = new Set<FileHandleType>();
  const cleanupError = (cause: unknown): DrainControlTransportError => {
    const retryCleanup = async (): Promise<void> => {
      if (await closeRetainedHandles(retained)) return;
      throw new DrainControlTransportError(
        'Drain control discovery cleanup remains pending.',
        'proved',
        null,
        retryCleanup,
      );
    };
    return new DrainControlTransportError(
      cause instanceof Error ? cause.message : String(cause),
      'proved',
      null,
      retryCleanup,
    );
  };
  let current: ReadRecordResult | null;
  try {
    current = await readRecordStrict(directory, retained);
  } catch (error) {
    if (retained.size > 0) throw cleanupError(error);
    throw error;
  }
  if (retained.size > 0)
    throw cleanupError('Drain control discovery cleanup is pending.');
  if (current === null)
    throw recordError('No drain control endpoint is published.');
  return current.record;
}

function rawRecordIsOwnedFile(uid: number, mode: number): boolean {
  return (
    ownedByProcess(uid) &&
    privateModeIsValid(mode) &&
    (process.platform === 'win32' || (mode & 0o777) === 0o600)
  );
}

interface PublicationIdentity {
  readonly dev: number | bigint;
  readonly ino: number | bigint;
}

interface PublicationState {
  readonly directoryIdentity: OwnedPath;
  readonly handles: Set<FileHandleType>;
  tempHandle: FileHandleType | null;
  tempPath: string | null;
  expectedText: string | null;
  tempIdentity: PublicationIdentity | null;
  publishedIdentity: PublicationIdentity | null;
  published: boolean;
}

async function directoryIdentityMatches(
  expected: OwnedPath,
  directory: string,
): Promise<boolean> {
  try {
    const current = await inspectControlDirectory(directory, false);
    return (
      current !== null &&
      current.dev === expected.dev &&
      current.ino === expected.ino
    );
  } catch {
    return false;
  }
}

async function handleIsOpen(handle: FileHandleType): Promise<boolean> {
  try {
    await handle.stat();
    return true;
  } catch (error) {
    return (error as NodeJS.ErrnoException).code !== 'EBADF';
  }
}

async function closePublicationHandle(
  state: PublicationState,
  handle: FileHandleType,
): Promise<boolean> {
  try {
    await handle.close();
    state.handles.delete(handle);
    if (state.tempHandle === handle) state.tempHandle = null;
    return true;
  } catch {
    return false;
  }
}

async function identityAtPath(
  target: string,
): Promise<PublicationIdentity | null> {
  let stats: Awaited<ReturnType<typeof fs.lstat>>;
  try {
    stats = await fs.lstat(target);
  } catch (error) {
    if ((error as NodeJS.ErrnoException).code === 'ENOENT') return null;
    throw error;
  }
  return { dev: stats.dev, ino: stats.ino };
}

async function closeRetainedHandles(
  handles: Set<FileHandleType>,
  onClosed?: (handle: FileHandleType) => void,
): Promise<boolean> {
  let complete = true;
  for (const handle of [...handles]) {
    if (!(await handleIsOpen(handle))) {
      handles.delete(handle);
      onClosed?.(handle);
      continue;
    }
    try {
      await handle.close();
      handles.delete(handle);
      onClosed?.(handle);
    } catch {
      complete = false;
    }
  }
  return complete;
}

/**
 * Prove that the path still names the exact file this transport published:
 * same inode as the temporary file that was renamed, and the exact emitted
 * bytes. A replacement at the same path is never adopted or deleted.
 */
async function capturePublishedPublication(
  state: PublicationState,
  directory: string,
): Promise<boolean> {
  try {
    if (!(await directoryIdentityMatches(state.directoryIdentity, directory))) {
      state.published = false;
      return true;
    }
    const raw = await readRecordRaw(directory, state.handles);
    if (raw === null) {
      state.published = false;
      return true;
    }
    if (state.tempIdentity === null) return false;
    if (
      raw.dev !== state.tempIdentity.dev ||
      raw.ino !== state.tempIdentity.ino
    ) {
      state.published = false;
      return true;
    }
    if (state.expectedText === null || raw.text !== state.expectedText) {
      state.published = false;
      return true;
    }
    state.publishedIdentity = { dev: raw.dev, ino: raw.ino };
    state.published = true;
    return true;
  } catch {
    return false;
  }
}

async function cleanupPublication(
  state: PublicationState,
  directory: string,
): Promise<boolean> {
  if (state.tempIdentity === null && state.tempHandle !== null) {
    try {
      const stats = await state.tempHandle.stat();
      state.tempIdentity = { dev: stats.dev, ino: stats.ino };
    } catch {
      // A transient observation failure must not release the only source of
      // creation identity. Keep this exact handle open and open no new owner.
      return false;
    }
  }
  if (state.tempIdentity === null && state.tempPath !== null) {
    // No retained handle can prove creation identity. Keep the unproved path
    // pending unless it is already absent; never open a read owner for it.
    try {
      if ((await identityAtPath(state.tempPath)) !== null) return false;
      state.tempPath = null;
    } catch {
      return false;
    }
  }
  // Close every retained handle before removing its path; an unclosed handle
  // keeps the exact cleanup pending instead of being forgotten. If a prior
  // handle cannot close, return pending immediately and open no new read owner.
  const handlesClosed = await closeRetainedHandles(state.handles, (handle) => {
    if (state.tempHandle === handle) state.tempHandle = null;
  });
  if (!handlesClosed) return false;
  if (!(await directoryIdentityMatches(state.directoryIdentity, directory))) {
    // The owned directory was replaced. Do not touch paths that now belong to
    // another directory owner; our publication is no longer reachable.
    state.tempPath = null;
    state.published = false;
    return true;
  }
  let complete = true;
  if (state.tempPath !== null) {
    const tempPath = state.tempPath;
    try {
      if (state.tempIdentity === null) {
        // Bytes are not deletion authority. Without the created inode the path
        // cannot be proved ours: if it is gone, our temporary is gone; if it
        // still exists, retain the unproved path as pending and never delete.
        const current = await identityAtPath(tempPath);
        if (current === null) state.tempPath = null;
        else complete = false;
      } else {
        const current = await identityAtPath(tempPath);
        if (current === null) {
          state.tempPath = null;
        } else if (
          current.dev === state.tempIdentity.dev &&
          current.ino === state.tempIdentity.ino
        ) {
          await fs.unlink(tempPath);
          state.tempPath = null;
        } else {
          // A replacement owns the path now; preserve it.
          state.tempPath = null;
        }
      }
    } catch {
      complete = false;
    }
  }
  if (
    !state.published &&
    state.expectedText !== null &&
    state.tempPath === null
  ) {
    if (!(await capturePublishedPublication(state, directory)))
      complete = false;
  }
  if (state.published) {
    try {
      const raw = await readRecordRaw(directory, state.handles);
      if (raw === null) {
        state.published = false;
      } else if (
        state.publishedIdentity === null ||
        raw.dev !== state.publishedIdentity.dev ||
        raw.ino !== state.publishedIdentity.ino
      ) {
        // A replacement owns the path now; never delete it.
        state.published = false;
      } else if (
        state.expectedText === null ||
        raw.text !== state.expectedText
      ) {
        // The inode survived but its bytes are no longer ours; never delete it.
        state.published = false;
      } else {
        await fs.unlink(recordPath(directory));
        state.published = false;
      }
    } catch {
      complete = false;
    }
  }
  // A cleanup read may have retained a handle whose close failed. Do not
  // report complete while any exact handle remains open.
  if (
    !(await closeRetainedHandles(state.handles, (handle) => {
      if (state.tempHandle === handle) state.tempHandle = null;
    }))
  )
    complete = false;
  return complete;
}

async function publishRecord(
  directory: string,
  record: DrainControlEndpoint,
  publication: PublicationState,
): Promise<void> {
  if (
    !(await directoryIdentityMatches(publication.directoryIdentity, directory))
  )
    throw new DrainControlTransportError(
      'The drain control directory changed before publication.',
      'proved',
      null,
    );
  let existing: ReadRecordResult | null = null;
  try {
    existing = await readRecordStrict(directory, publication.handles);
  } catch (error) {
    if (!(error instanceof DrainControlTransportError)) throw error;
    const stats = await fs.lstat(recordPath(directory)).catch(() => null);
    if (
      stats === null ||
      !stats.isFile() ||
      stats.isSymbolicLink() ||
      stats.nlink !== 1 ||
      !rawRecordIsOwnedFile(stats.uid, stats.mode)
    )
      throw error;
    await fs.unlink(recordPath(directory));
  }
  if (existing !== null) {
    if (existing.record.installationId !== record.installationId)
      throw new DrainControlTransportError(
        'Existing drain control record belongs to another installation.',
        'proved',
        null,
      );
    const again = await readRecordStrict(directory, publication.handles);
    if (
      again === null ||
      again.dev !== existing.dev ||
      again.ino !== existing.ino ||
      again.record.nonce !== existing.record.nonce
    )
      throw new DrainControlTransportError(
        'Existing drain control record changed during replacement.',
        'proved',
        null,
      );
    await fs.unlink(recordPath(directory));
  }
  const target = recordPath(directory);
  const temporary = `${target}.${record.nonce}.tmp`;
  const text = `${JSON.stringify(record)}\n`;
  // Ownership begins only after the exclusive create succeeds. A collision
  // must not make cleanup delete a file this transport never created.
  const handle = await fs.open(
    temporary,
    fsConstants.O_WRONLY | fsConstants.O_CREAT | fsConstants.O_EXCL,
    0o600,
  );
  publication.handles.add(handle);
  publication.tempHandle = handle;
  publication.tempPath = temporary;
  publication.expectedText = text;
  const stats = await handle.stat();
  publication.tempIdentity = { dev: stats.dev, ino: stats.ino };
  await handle.writeFile(text, 'utf8');
  await handle.sync();
  if (!(await closePublicationHandle(publication, handle))) {
    // The exact unclosed handle and temporary path stay in the publication
    // state for cleanup retries.
    throw new DrainControlTransportError(
      'The drain control publication handle could not be closed; its exact cleanup is retained.',
      'proved',
      null,
    );
  }
  await fs.rename(temporary, target);
  publication.tempPath = null;
  if (
    !(await capturePublishedPublication(publication, directory)) ||
    !publication.published
  ) {
    throw new DrainControlTransportError(
      'The published drain control record could not be proved.',
      'proved',
      null,
    );
  }
}

function delay(milliseconds: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, milliseconds));
}

function jsonLine(value: unknown): Buffer {
  return Buffer.from(`${JSON.stringify(value)}\n`, 'utf8');
}

function errorResponse(
  id: string | number | null,
  code: number,
  message: string,
): {
  jsonrpc: '2.0';
  id: string | number | null;
  error: { code: number; message: string };
} {
  return { jsonrpc: '2.0', id, error: { code, message } };
}

function requestClose(socket: net.Socket): void {
  try {
    socket.end();
  } catch {
    socket.destroy();
  }
}

async function writeBounded(
  socket: net.Socket,
  payload: Buffer,
): Promise<boolean> {
  if (!socket.writable || socket.destroyed) return false;
  return new Promise((resolve) => {
    let settled = false;
    const timer = setTimeout(() => {
      if (settled) return;
      settled = true;
      socket.destroy();
      resolve(false);
    }, SERVER_WRITE_TIMEOUT_MS);
    timer.unref?.();
    socket.write(payload, (error?: Error | null) => {
      if (settled) return;
      settled = true;
      clearTimeout(timer);
      if (error) {
        socket.destroy();
        resolve(false);
      } else {
        resolve(true);
      }
    });
  });
}

async function closeServer(server: net.Server): Promise<void> {
  await new Promise<void>((resolve) => {
    try {
      server.close(() => resolve());
    } catch {
      resolve();
    }
  });
}

async function listen(server: net.Server, target: string): Promise<void> {
  await new Promise<void>((resolve, reject) => {
    const onError = (error: Error): void => {
      server.off('error', onError);
      reject(error);
    };
    server.once('error', onError);
    server.listen(target, () => {
      server.off('error', onError);
      resolve();
    });
  });
}

async function removeOwnedSocket(
  target: string,
  socketRoot: string,
): Promise<boolean> {
  if (process.platform === 'win32') return true;
  try {
    await fs.rm(target, { force: true });
    if (/^nrio-.{6,}$/.test(path.basename(socketRoot))) {
      try {
        await fs.rmdir(socketRoot);
      } catch (error) {
        if ((error as NodeJS.ErrnoException).code !== 'ENOENT') return false;
      }
    }
    return true;
  } catch {
    return false;
  }
}

export async function openDrainControlTransport(
  options: DrainControlTransportOptions,
): Promise<DrainControlTransport> {
  if (!isObject(options))
    throw new TypeError('Drain control options are required.');
  if (!path.isAbsolute(options.directory))
    throw new TypeError('The state directory must be absolute.');
  if (options.installationLifetimeOwned !== true)
    throw new DrainControlTransportError(
      'The installation lifetime is not held; refusing to publish a control endpoint.',
      'proved',
      null,
    );
  const directory = path.resolve(options.directory);
  const installationId = boundedIdentity(
    options.installationId,
    'installationId',
  );
  const brokerInstance = boundedIdentity(
    options.brokerInstance,
    'brokerInstance',
  );
  const requestMaxBytes = boundedByteCount(
    options.requestMaxBytes,
    'requestMaxBytes',
    1_048_576,
  );
  const resultMaxBytes = boundedByteCount(
    options.resultMaxBytes,
    'resultMaxBytes',
    CLIENT_MAX_RESPONSE_BYTES,
  );
  if (typeof options.dispatch !== 'function')
    throw new TypeError('dispatch must be a function.');

  const nonce = randomBytes(16).toString('hex');
  const token = randomBytes(32).toString('hex');
  const directoryIdentity = await inspectControlDirectory(directory, true);
  if (directoryIdentity === null)
    throw new DrainControlTransportError(
      'The drain control directory is unavailable.',
      'proved',
      null,
    );
  // The socket root exists before the endpoint is computed from it: the path
  // is bound into the record and the listener only after its directory is
  // allocated, owner-only and validated.
  const socketRoot =
    process.platform === 'win32' ? '' : await ensureControlSocketDirectory();
  const endpointPath = expectedEndpointPath(nonce, socketRoot);
  const record: DrainControlEndpoint = {
    v: 1,
    installationId,
    brokerInstance,
    nonce,
    endpoint: endpointPath,
    token,
  };

  let server: net.Server | undefined;
  let listenerClosing: Promise<boolean> | undefined;
  let listenerStopped = true;
  let closed = false;
  const sockets = new Set<net.Socket>();
  const jobs = new Map<number, string>();
  let nextJob = 0;
  let closePromise: Promise<DrainControlCloseResult> | undefined;
  const publication: PublicationState = {
    directoryIdentity,
    handles: new Set(),
    tempHandle: null,
    tempPath: null,
    expectedText: null,
    tempIdentity: null,
    publishedIdentity: null,
    published: false,
  };

  const stopListener = async (): Promise<boolean> => {
    if (server !== undefined) {
      const current = server;
      server = undefined;
      // server.close() stops new accepts synchronously; destroy the owned
      // sockets before awaiting so a held client cannot keep close pending.
      listenerClosing = closeServer(current).then(() => true);
    }
    for (const socket of sockets) socket.destroy();
    sockets.clear();
    if (listenerClosing === undefined) return listenerStopped;
    const stopped = await Promise.race([
      listenerClosing,
      delay(1_000).then(() => false),
    ]);
    if (stopped) {
      listenerClosing = undefined;
      listenerStopped = true;
    } else {
      listenerStopped = false;
    }
    return listenerStopped;
  };

  const cleanup = async (): Promise<boolean> => {
    const listener = await stopListener();
    const publicationClean = await cleanupPublication(publication, directory);
    const socketClean =
      listener && (await removeOwnedSocket(endpointPath, socketRoot));
    return publicationClean && socketClean;
  };

  const retryCleanup = async (): Promise<void> => {
    const complete = await cleanup();
    if (!complete)
      throw new DrainControlTransportError(
        'Drain control transport cleanup remains pending.',
        'proved',
        null,
        retryCleanup,
      );
  };

  const closeTransport = (): Promise<DrainControlCloseResult> => {
    if (closePromise !== undefined) return closePromise;
    closePromise = (async (): Promise<DrainControlCloseResult> => {
      closed = true;
      const stopped = await stopListener();
      const deadline = Date.now() + CLOSE_OBSERVE_MS;
      while (jobs.size > 0 && Date.now() < deadline) {
        await new Promise((resolve) => setTimeout(resolve, 10));
      }
      const pending: string[] = [...jobs.values()];
      if (!stopped) pending.push('listener');
      const publicationClean = await cleanupPublication(publication, directory);
      if (!publicationClean) pending.push('publication');
      if (stopped && !(await removeOwnedSocket(endpointPath, socketRoot)))
        pending.push('socket');
      if (
        jobs.size > 0 ||
        pending.includes('listener') ||
        pending.includes('publication') ||
        pending.includes('socket')
      ) {
        closePromise = undefined;
        return { complete: false, pending };
      }
      return { complete: true, pending: [] };
    })();
    return closePromise;
  };

  const sendFrame = async (
    socket: net.Socket,
    payload: Buffer,
  ): Promise<boolean> => {
    // Every written frame obeys the configured ceiling. A refusal or fallback
    // that cannot fit is never truncated; the socket closes without claiming a
    // delivered response.
    if (payload.byteLength > resultMaxBytes) {
      socket.destroy();
      return false;
    }
    return writeBounded(socket, payload);
  };

  const startJob = (
    socket: net.Socket,
    id: number | string,
    method: DrainControlMethod,
    params: Readonly<Record<string, unknown>>,
  ): void => {
    const key = ++nextJob;
    jobs.set(key, `${method}:${String(id)}`);
    void (async (): Promise<void> => {
      let response:
        | { jsonrpc: '2.0'; id: number | string; result: CallToolResult }
        | ReturnType<typeof errorResponse>;
      try {
        const result = await options.dispatch({ id, method, params });
        response = { jsonrpc: '2.0', id, result };
      } catch {
        response = errorResponse(id, -32603, 'dispatch failed');
      }
      try {
        if (!closed && !socket.destroyed) {
          let payload: Buffer;
          try {
            payload = jsonLine(response);
          } catch {
            payload = jsonLine(errorResponse(id, -32603, 'dispatch failed'));
          }
          if (payload.byteLength > resultMaxBytes) {
            payload = jsonLine(
              errorResponse(id, -32004, 'result exceeds bound'),
            );
          }
          await sendFrame(socket, payload);
        }
      } finally {
        requestClose(socket);
      }
    })()
      .catch(() => undefined)
      .finally(() => {
        jobs.delete(key);
      });
  };

  const failFrame = (
    socket: net.Socket,
    code: number,
    message: string,
    id: number | string | null,
  ): void => {
    void sendFrame(socket, jsonLine(errorResponse(id, code, message))).finally(
      () => requestClose(socket),
    );
  };

  const handleSocket = (socket: net.Socket): void => {
    if (closed) {
      socket.destroy();
      return;
    }
    if (sockets.size >= DRAIN_CONTROL_MAX_CONNECTIONS) {
      socket.on('error', () => undefined);
      failFrame(socket, -32002, 'control transport busy', null);
      return;
    }
    sockets.add(socket);
    let buffer = Buffer.alloc(0);
    let handled = false;
    const readTimer = setTimeout(() => {
      if (handled || socket.destroyed) return;
      handled = true;
      failFrame(socket, -32005, 'request timeout', null);
    }, SERVER_READ_TIMEOUT_MS);
    readTimer.unref?.();

    socket.on('data', (chunk: Buffer) => {
      if (handled) return;
      if (buffer.byteLength + chunk.byteLength > requestMaxBytes) {
        handled = true;
        clearTimeout(readTimer);
        failFrame(socket, -32003, 'request exceeds bound', null);
        return;
      }
      buffer = Buffer.concat([buffer, chunk]);
      const newline = buffer.indexOf(0x0a);
      if (newline === -1) return;
      const line = buffer.subarray(0, newline);
      const rest = buffer.subarray(newline + 1);
      handled = true;
      clearTimeout(readTimer);
      if (rest.toString('utf8').trim().length > 0) {
        failFrame(socket, -32600, 'one request per connection', null);
        return;
      }
      let parsed: unknown;
      try {
        parsed = JSON.parse(line.toString('utf8'));
      } catch {
        failFrame(socket, -32700, 'invalid JSON', null);
        return;
      }
      if (
        !isObject(parsed) ||
        !hasExactKeys(parsed, ['jsonrpc', 'id', 'method', 'params', 'auth'])
      ) {
        failFrame(socket, -32600, 'invalid request', null);
        return;
      }
      const candidateId = parsed['id'];
      if (parsed['jsonrpc'] !== '2.0' || !isRequestId(candidateId)) {
        failFrame(socket, -32600, 'invalid request', null);
        return;
      }
      const methodValue = parsed['method'];
      if (
        typeof methodValue !== 'string' ||
        !(DRAIN_CONTROL_METHODS as readonly string[]).includes(methodValue)
      ) {
        failFrame(socket, -32600, 'invalid request', candidateId);
        return;
      }
      const params = parsed['params'];
      if (!isObject(params)) {
        failFrame(socket, -32600, 'invalid request', candidateId);
        return;
      }
      const auth = parsed['auth'];
      if (!isObject(auth) || !hasExactKeys(auth, ['token', 'brokerInstance'])) {
        failFrame(socket, -32600, 'invalid request', candidateId);
        return;
      }
      const authToken = auth['token'];
      const authBroker = auth['brokerInstance'];
      if (typeof authToken !== 'string' || typeof authBroker !== 'string') {
        failFrame(socket, -32600, 'invalid request', candidateId);
        return;
      }
      if (
        !equalSecret(authToken, record.token) ||
        !equalSecret(authBroker, record.brokerInstance)
      ) {
        failFrame(socket, -32001, 'unauthorized', candidateId);
        return;
      }
      if (jobs.size >= DRAIN_CONTROL_MAX_JOBS) {
        failFrame(socket, -32002, 'control transport busy', candidateId);
        return;
      }
      startJob(socket, candidateId, methodValue as DrainControlMethod, params);
    });
    socket.on('error', () => undefined);
    socket.on('close', () => {
      sockets.delete(socket);
      clearTimeout(readTimer);
    });
  };

  try {
    server = net.createServer({ allowHalfOpen: false }, handleSocket);
    await listen(server, endpointPath);
    if (process.platform !== 'win32') await fs.chmod(endpointPath, 0o600);
    await publishRecord(directory, record, publication);
  } catch (error) {
    let complete = false;
    try {
      complete = await cleanup();
    } catch {
      complete = false;
    }
    if (complete) throw error;
    const startup =
      error instanceof DrainControlTransportError
        ? error
        : new DrainControlTransportError(
            error instanceof Error ? error.message : String(error),
            'proved',
            null,
          );
    throw new DrainControlTransportError(
      startup.message,
      startup.certainty,
      startup.requestId,
      retryCleanup,
    );
  }

  return { close: closeTransport };
}

function validateClientEndpoint(
  endpoint: DrainControlEndpoint,
): DrainControlEndpoint {
  if (!isObject(endpoint))
    throw new DrainControlTransportError(
      'Drain control endpoint is required.',
      'proved',
      null,
    );
  const validated = validateEndpointShape(endpoint);
  return validated;
}

/**
 * Perform exactly one bounded request against a live broker endpoint.
 * Resolves only after a matching complete reply. Never spawns a process, opens
 * a store, retries the request or invents a drain decision.
 */
export async function callDrainControlEndpoint(
  endpoint: DrainControlEndpoint,
  request: DrainControlRequest,
  options: { readonly timeoutMs: number },
): Promise<CallToolResult> {
  const record = validateClientEndpoint(endpoint);
  if (!isRequestId(request?.id))
    throw new DrainControlTransportError(
      'The request id must be a bounded string or number.',
      'proved',
      null,
    );
  const id = request.id;
  if (!(DRAIN_CONTROL_METHODS as readonly string[]).includes(request.method))
    throw new DrainControlTransportError(
      'The request method is not a drain control method.',
      'proved',
      id,
    );
  if (!isObject(request.params))
    throw new DrainControlTransportError(
      'The request params must be an object.',
      'proved',
      id,
    );
  const timeoutMs = boundedClientTimeout(options?.timeoutMs);
  let body: Buffer;
  try {
    body = jsonLine({
      jsonrpc: '2.0',
      id,
      method: request.method,
      params: request.params,
      auth: { token: record.token, brokerInstance: record.brokerInstance },
    });
  } catch {
    throw new DrainControlTransportError(
      'The request could not be serialized.',
      'proved',
      id,
    );
  }
  if (body.byteLength > CLIENT_MAX_REQUEST_BYTES)
    throw new DrainControlTransportError(
      'The request exceeds the local bound.',
      'proved',
      id,
    );

  return new Promise<CallToolResult>((resolve, reject) => {
    let settled = false;
    let sendAttempted = false;
    let buffer = Buffer.alloc(0);
    const deadline: { timer?: NodeJS.Timeout } = {};
    const socket = net.connect(record.endpoint);
    const certaintyNow = (): 'proved' | 'uncertain' =>
      sendAttempted ? 'uncertain' : 'proved';

    const finish = (
      error?: DrainControlTransportError,
      result?: CallToolResult,
    ) => {
      if (settled) return;
      settled = true;
      if (deadline.timer !== undefined) clearTimeout(deadline.timer);
      socket.destroy();
      if (error !== undefined) reject(error);
      else resolve(result as CallToolResult);
    };

    deadline.timer = setTimeout(() => {
      finish(
        new DrainControlTransportError(
          sendAttempted
            ? 'The drain control request timed out; the command may have executed.'
            : 'The drain control request timed out before it was sent.',
          certaintyNow(),
          id,
        ),
      );
    }, timeoutMs);
    deadline.timer.unref?.();

    socket.on('connect', () => {
      // The frontier is the write attempt, not the acknowledged write.
      sendAttempted = true;
      socket.write(body);
    });
    socket.on('data', (chunk: Buffer) => {
      if (settled) return;
      if (buffer.byteLength + chunk.byteLength > CLIENT_MAX_RESPONSE_BYTES) {
        finish(
          new DrainControlTransportError(
            'The drain control response exceeded the local bound.',
            certaintyNow(),
            id,
          ),
        );
        return;
      }
      buffer = Buffer.concat([buffer, chunk]);
      const newline = buffer.indexOf(0x0a);
      if (newline === -1) return;
      const line = buffer.subarray(0, newline).toString('utf8');
      let parsed: unknown;
      try {
        parsed = JSON.parse(line);
      } catch {
        finish(
          new DrainControlTransportError(
            'The drain control response was not JSON.',
            certaintyNow(),
            id,
          ),
        );
        return;
      }
      if (
        !isObject(parsed) ||
        parsed['jsonrpc'] !== '2.0' ||
        parsed['id'] !== id
      ) {
        finish(
          new DrainControlTransportError(
            'The drain control response did not match the request.',
            certaintyNow(),
            id,
          ),
        );
        return;
      }
      if (isObject(parsed['error'])) {
        const error = parsed['error'];
        const code = error['code'];
        const message = error['message'];
        if (typeof code !== 'number' || typeof message !== 'string') {
          finish(
            new DrainControlTransportError(
              'The drain control error response was malformed.',
              certaintyNow(),
              id,
            ),
          );
          return;
        }
        const preDispatch =
          code === -32001 ||
          code === -32002 ||
          code === -32003 ||
          code === -32005 ||
          code === -32600 ||
          code === -32601 ||
          code === -32700;
        finish(
          new DrainControlTransportError(
            message,
            preDispatch ? 'proved' : 'uncertain',
            id,
          ),
        );
        return;
      }
      if (
        !isObject(parsed['result']) ||
        !Array.isArray(parsed['result']['content'])
      ) {
        finish(
          new DrainControlTransportError(
            'The drain control response carried no bounded tool result.',
            certaintyNow(),
            id,
          ),
        );
        return;
      }
      finish(undefined, parsed['result'] as unknown as CallToolResult);
    });
    socket.on('error', () => {
      finish(
        new DrainControlTransportError(
          sendAttempted
            ? 'The drain control endpoint failed after the request was sent; the command may have executed.'
            : 'The drain control endpoint is unavailable before the request was sent.',
          certaintyNow(),
          id,
        ),
      );
    });
    socket.on('close', () => {
      if (settled) return;
      finish(
        new DrainControlTransportError(
          sendAttempted
            ? 'The drain control connection closed before a complete reply; the command may have executed.'
            : 'The drain control connection closed before the request was sent.',
          certaintyNow(),
          id,
        ),
      );
    });
  });
}
