/** SPDX-License-Identifier: Apache-2.0 */

/**
 * Standalone read-only artifact catalog and export command.
 *
 * It reads manifests and retained bytes from one state directory and never
 * starts a broker, a kernel or a native worker. It also never writes the state
 * directory: no directory is created, no identity file is minted, no orphan is
 * reconciled, and no pin is recorded. The only write it performs is the
 * caller-chosen export destination, which must stay outside the state
 * directory.
 */

import { constants } from 'node:fs';
import { open, readdir, realpath, stat } from 'node:fs/promises';
import { isAbsolute, join, relative, resolve, sep } from 'node:path';

import { decodePage } from './output/decoder.js';
import type { DecoderName } from './output/decoder.js';
import { exportManaged } from './artifacts/export.js';
import { MANIFEST_SUFFIX } from './artifacts/paths.js';
import { ManifestError, readManifestFile } from './artifacts/manifest.js';
import type { ArtifactManifest } from './types.js';

export interface CatalogCliOptions {
  /** Already resolved by the executable; an explicit --state-dir overrides it. */
  readonly stateDirectory: string;
  readonly stdout: { write(text: string): unknown };
  readonly stderr: { write(text: string): unknown };
  /** Local installation identity, or null when this state directory has none. */
  readonly localHostId: string | null;
}

const USAGE = `Usage: node-repl-io-experimental artifact <command> [options]
  list [--state STATE] [--cursor ARTIFACT_ID] [--page-max N]
  show --artifact ID
  read --artifact ID [--offset N] [--max-bytes N] [--decoder NAME]
  export --artifact ID --destination PATH [--overwrite]
Options: --state-dir DIRECTORY --json --help
Read-only: never starts a broker, a kernel or a worker and never writes the state directory.
Decoders: utf-8, utf-8-lossy, utf-16le, system-codepage, bytes.
`;

const ARTIFACT_ID = /^[0-9a-f]{32}$/;
const DECODERS: ReadonlySet<string> = new Set<DecoderName>([
  'utf-8',
  'utf-8-lossy',
  'utf-16le',
  'system-codepage',
  'bytes',
]);
const MAX_PREVIEW_BYTES = 262_144;
const DEFAULT_PAGE_MAX = 32;
const MAX_PAGE_MAX = 1_000;
const STATES = new Set([
  'partial',
  'uncertain',
  'complete',
  'expired',
  'released',
]);

class UsageError extends Error {}

interface Parsed {
  readonly command: 'list' | 'show' | 'read' | 'export';
  readonly directory: string;
  readonly json: boolean;
  readonly params: Readonly<Record<string, string>>;
  readonly switches: ReadonlySet<string>;
}

function parse(args: readonly string[], stateDirectory: string): Parsed | null {
  if (args.length === 1 && (args[0] === '--help' || args[0] === 'help'))
    return null;
  const values = new Map<string, string>();
  const switches = new Set<string>();
  let command: Parsed['command'] | undefined;
  for (let index = 0; index < args.length; index += 1) {
    const arg = args[index] as string;
    if (!arg.startsWith('--')) {
      if (
        command !== undefined ||
        !['list', 'show', 'read', 'export'].includes(arg)
      )
        throw new UsageError(
          'Expected one artifact command and named options.',
        );
      command = arg as Parsed['command'];
      continue;
    }
    const equal = arg.indexOf('=');
    const flag = equal < 0 ? arg : arg.slice(0, equal);
    if (values.has(flag) || switches.has(flag))
      throw new UsageError('Duplicate option.');
    if (flag === '--json' || flag === '--overwrite') {
      if (equal >= 0)
        throw new UsageError('Boolean flags do not take a value.');
      switches.add(flag);
      continue;
    }
    if (
      ![
        '--state-dir',
        '--state',
        '--cursor',
        '--page-max',
        '--artifact',
        '--offset',
        '--max-bytes',
        '--decoder',
        '--destination',
      ].includes(flag)
    )
      throw new UsageError('Unknown artifact option.');
    const value = equal < 0 ? args[++index] : arg.slice(equal + 1);
    if (value === undefined || value.length === 0)
      throw new UsageError('Option requires a value.');
    values.set(flag, value);
  }
  if (command === undefined)
    throw new UsageError('Expected one artifact command.');
  const directory = values.get('--state-dir') ?? stateDirectory;
  values.delete('--state-dir');
  return {
    command,
    directory: resolve(directory),
    json: switches.has('--json'),
    params: Object.fromEntries(values),
    switches,
  };
}

function exact(value: string | undefined, minimum: number, maximum: number) {
  if (value === undefined || !/^(0|[1-9][0-9]*)$/.test(value))
    throw new UsageError('Expected an exact integer option.');
  const parsed = Number(value);
  if (!Number.isSafeInteger(parsed) || parsed < minimum || parsed > maximum)
    throw new UsageError('Numeric option is outside its supported range.');
  return parsed;
}

function artifactId(value: string | undefined): string {
  if (value === undefined || !ARTIFACT_ID.test(value))
    throw new UsageError('Expected one managed artifact identity.');
  return value;
}

interface ScanEntry {
  readonly artifactId: string;
  readonly manifest: ArtifactManifest | null;
  readonly reason: string | null;
}

interface Scan {
  /** Canonical artifact directory, or null when it does not exist. */
  readonly directory: string | null;
  readonly entries: ScanEntry[];
}

/** Read-only enumeration: no directory is created and nothing is reconciled. */
async function scan(root: string): Promise<Scan> {
  let directory: string;
  try {
    const stats = await stat(root);
    if (!stats.isDirectory()) return { directory: null, entries: [] };
    directory = await realpath(root);
  } catch {
    return { directory: null, entries: [] };
  }
  let names: string[];
  try {
    names = await readdir(directory);
  } catch {
    return { directory, entries: [] };
  }
  const entries: ScanEntry[] = [];
  for (const name of names.sort()) {
    if (!name.endsWith(MANIFEST_SUFFIX)) continue;
    const id = name.slice(0, 32);
    if (!ARTIFACT_ID.test(id)) continue;
    try {
      const manifest = await readManifestFile(
        join(directory, name),
        () => undefined,
      );
      entries.push({ artifactId: id, manifest, reason: null });
    } catch (error) {
      entries.push({
        artifactId: id,
        manifest: null,
        reason:
          error instanceof ManifestError || error instanceof Error
            ? error.message
            : 'manifest could not be read',
      });
    }
  }
  return { directory, entries };
}

function hostMatch(manifest: ArtifactManifest, localHostId: string | null) {
  if (localHostId === null) return null;
  return (
    manifest.hostId === localHostId && manifest.installationId === localHostId
  );
}

function receiptOf(
  manifest: ArtifactManifest,
  directory: string,
  localHostId: string | null,
): Record<string, unknown> {
  return {
    artifactId: manifest.artifactId,
    state: manifest.state,
    hostId: manifest.hostId,
    installationId: manifest.installationId,
    origin: manifest.origin,
    byteRange: manifest.byteRange,
    digest: manifest.digest,
    mediaType: manifest.mediaType,
    createdAt: manifest.createdAt,
    retentionDeadline: manifest.retentionDeadline,
    expiresAt: manifest.expiresAt,
    releasedAt: manifest.releasedAt,
    cleanup: manifest.cleanup,
    localPath: join(directory, manifest.data.file),
    hostMatch: hostMatch(manifest, localHostId),
  };
}

interface Loaded {
  readonly manifest: ArtifactManifest;
  readonly dataPath: string;
}

async function load(
  directory: string,
  id: string,
  localHostId: string | null,
): Promise<Loaded> {
  let manifest: ArtifactManifest;
  try {
    manifest = await readManifestFile(
      join(directory, `${id}${MANIFEST_SUFFIX}`),
      () => undefined,
    );
  } catch (error) {
    throw new CommandError(
      'ARTIFACT_NOT_FOUND',
      error instanceof Error ? error.message : 'manifest could not be read',
    );
  }
  if (hostMatch(manifest, localHostId) === false)
    throw new CommandError(
      'ARTIFACT_NOT_FOUND',
      `artifact belongs to installation ${manifest.hostId}, not this one (${localHostId ?? 'unknown'})`,
    );
  const dataPath = resolve(directory, manifest.data.file);
  const rel = relative(directory, dataPath);
  if (rel.length === 0 || rel === '..' || rel.startsWith('..' + sep))
    throw new CommandError(
      'ARTIFACT_NOT_FOUND',
      'the manifest data path is outside the artifact directory',
    );
  return { manifest, dataPath };
}

class CommandError extends Error {
  readonly code: string;
  constructor(code: string, message: string) {
    super(message);
    this.code = code;
    this.name = 'CommandError';
  }
}

function stateGate(manifest: ArtifactManifest): void {
  if (manifest.state === 'expired')
    throw new CommandError('ARTIFACT_EXPIRED', 'the artifact expired');
  if (manifest.state === 'released')
    throw new CommandError('ARTIFACT_RELEASED', 'the artifact was released');
}

function outsideState(stateDirectory: string, destination: string): boolean {
  const rel = relative(stateDirectory, resolve(destination));
  return (
    rel.length > 0 && (rel === '..' || rel.startsWith('..') || isAbsolute(rel))
  );
}

async function readRange(
  loaded: Loaded,
  offset: number,
  maxBytes: number,
  decoder: DecoderName,
): Promise<Record<string, unknown>> {
  stateGate(loaded.manifest);
  if (decoder === 'system-codepage')
    throw new CommandError(
      'CAPABILITY_UNAVAILABLE',
      'system-codepage preview needs a native encoding provider, which this command does not start',
    );
  const end = loaded.manifest.byteRange.end;
  if (offset >= end && end > 0)
    throw new CommandError(
      'STREAM_CURSOR_OUT_OF_RANGE',
      `offset ${offset} is outside the retained range 0..${end}`,
    );
  const length = Math.min(maxBytes, Math.max(0, end - offset));
  const buffer = Buffer.alloc(length);
  if (length > 0) {
    const handle = await open(loaded.dataPath, 'r');
    try {
      let read = 0;
      while (read < length) {
        const { bytesRead } = await handle.read(
          buffer,
          read,
          length - read,
          offset + read,
        );
        if (bytesRead === 0) break;
        read += bytesRead;
      }
      if (read < length)
        throw new CommandError(
          'ARTIFACT_NOT_FOUND',
          'the retained data is shorter than its manifest declares',
        );
    } finally {
      await handle.close().catch(() => undefined);
    }
  }
  const page = decodePage(buffer, decoder, {
    final: offset + length >= end,
    withOffsets: false,
  });
  return {
    artifactId: loaded.manifest.artifactId,
    offset,
    end,
    bytes: length,
    decoder,
    encoding: page.encoding,
    data: page.text,
    cursor: offset + page.bytesConsumed,
  };
}

function errorText(error: unknown): { code: string; message: string } {
  if (error instanceof CommandError)
    return { code: error.code, message: error.message };
  if (error instanceof UsageError)
    return { code: 'ARGUMENT_INVALID', message: error.message };
  return {
    code: 'INTERNAL',
    message: error instanceof Error ? error.message : String(error),
  };
}

function emit(
  options: CatalogCliOptions,
  json: boolean,
  body: Record<string, unknown>,
  text: readonly string[],
): void {
  options.stdout.write(
    json ? `${JSON.stringify(body)}\n` : `${text.join('\n')}\n`,
  );
}

function receiptLines(receipts: ReadonlyArray<Record<string, unknown>>) {
  return receipts.map((receipt) =>
    [
      String(receipt['artifactId']),
      String(receipt['state']),
      String(
        receipt['byteRange'] && (receipt['byteRange'] as { end: unknown }).end,
      ),
      receipt['digest'] === null ? '-' : 'sha-256',
      String(receipt['expiresAt'] ?? 'pinned'),
      String(receipt['hostMatch']),
    ].join(' '),
  );
}

export async function runCatalogCli(
  args: readonly string[],
  options: CatalogCliOptions,
): Promise<number> {
  let parsed: Parsed | null;
  try {
    parsed = parse(args, options.stateDirectory);
  } catch (error) {
    const failure = errorText(error);
    options.stderr.write(`${failure.message}\n${USAGE}`);
    return 2;
  }
  if (parsed === null) {
    options.stdout.write(USAGE);
    return 0;
  }
  const root = join(parsed.directory, 'artifacts');
  try {
    if (parsed.command === 'list') {
      const pageMax =
        parsed.params['--page-max'] === undefined
          ? DEFAULT_PAGE_MAX
          : exact(parsed.params['--page-max'], 1, MAX_PAGE_MAX);
      const wanted = parsed.params['--state'];
      if (wanted !== undefined && !STATES.has(wanted))
        throw new UsageError('Unknown artifact state filter.');
      const cursor = parsed.params['--cursor'];
      const scanned = await scan(root);
      const directory = scanned.directory ?? root;
      const readable = scanned.entries.filter(
        (entry): entry is ScanEntry & { manifest: ArtifactManifest } =>
          entry.manifest !== null,
      );
      const filtered = readable.filter(
        (entry) => wanted === undefined || entry.manifest.state === wanted,
      );
      const start =
        cursor === undefined
          ? 0
          : filtered.findIndex((entry) => entry.artifactId === cursor) + 1;
      const page = filtered.slice(start, start + pageMax);
      const nextCursor =
        start + page.length < filtered.length && page.length > 0
          ? (page[page.length - 1]?.artifactId ?? null)
          : null;
      const receipts = page.map((entry) =>
        receiptOf(entry.manifest, directory, options.localHostId),
      );
      const quarantined = scanned.entries
        .filter((entry) => entry.manifest === null)
        .map((entry) => ({
          artifactId: entry.artifactId,
          reason: entry.reason,
        }));
      emit(
        options,
        parsed.json,
        {
          ok: true,
          command: 'list',
          directory: scanned.directory,
          localHostId: options.localHostId,
          artifacts: receipts,
          nextCursor,
          quarantined,
        },
        [
          `artifacts ${filtered.length} shown ${receipts.length}`,
          ...receiptLines(receipts),
          ...(nextCursor === null ? [] : [`next ${nextCursor}`]),
          ...quarantined.map(
            (entry) =>
              `quarantined ${entry.artifactId} ${String(entry.reason)}`,
          ),
        ],
      );
      return 0;
    }

    const scanned = await scan(root);
    if (scanned.directory === null)
      throw new CommandError(
        'ARTIFACT_NOT_FOUND',
        'this state directory holds no artifact catalog',
      );
    const id = artifactId(parsed.params['--artifact']);
    const located = await load(scanned.directory, id, options.localHostId);

    if (parsed.command === 'show') {
      const receipt = receiptOf(
        located.manifest,
        scanned.directory,
        options.localHostId,
      );
      let size: number | null = null;
      try {
        size = (await stat(located.dataPath)).size;
      } catch {
        size = null;
      }
      const body = {
        ok: true,
        command: 'show',
        artifact: receipt,
        data: { path: located.dataPath, present: size !== null, size },
      };
      emit(options, parsed.json, body, [
        `artifact ${id} ${located.manifest.state}`,
        `origin ${located.manifest.origin.kind}`,
        `bytes ${located.manifest.byteRange.end}`,
        `data ${located.dataPath} ${size === null ? 'missing' : String(size)}`,
      ]);
      return 0;
    }

    if (parsed.command === 'read') {
      const offset =
        parsed.params['--offset'] === undefined
          ? 0
          : exact(parsed.params['--offset'], 0, Number.MAX_SAFE_INTEGER);
      const maxBytes = exact(
        parsed.params['--max-bytes'] ?? String(MAX_PREVIEW_BYTES),
        1,
        MAX_PREVIEW_BYTES,
      );
      const name = parsed.params['--decoder'] ?? 'utf-8';
      if (!DECODERS.has(name))
        throw new UsageError('Unknown artifact decoder.');
      const range = await readRange(
        located,
        offset,
        maxBytes,
        name as DecoderName,
      );
      emit(options, parsed.json, { ok: true, command: 'read', ...range }, [
        `artifact ${id} ${String(range['decoder'])} ${String(range['bytes'])} bytes`,
        String(range['data']),
      ]);
      return 0;
    }

    const destination = parsed.params['--destination'];
    if (destination === undefined || destination.length === 0)
      throw new UsageError('Expected a user-sink destination.');
    if (!outsideState(parsed.directory, destination))
      throw new CommandError(
        'ARGUMENT_INVALID',
        'the destination must be outside the state directory',
      );
    stateGate(located.manifest);
    const outcome = await exportManaged({
      source: located.dataPath,
      destination: resolve(destination),
      overwrite: parsed.switches.has('--overwrite'),
      digestRequested: located.manifest.digest !== null,
      expectedDigest: located.manifest.digest,
      retainClose: () => undefined,
    });
    if (!outcome.ok)
      throw new CommandError(outcome.error.code, outcome.error.message);
    const body = {
      ok: true,
      command: 'export',
      artifactId: id,
      destination: resolve(destination),
      bytes: outcome.bytes,
      digest: outcome.digest,
    };
    emit(options, parsed.json, body, [
      `exported ${id} ${outcome.bytes} bytes to ${resolve(destination)}`,
      outcome.digest === null
        ? 'digest not requested'
        : `sha-256 ${outcome.digest.hex}`,
    ]);
    return 0;
  } catch (error) {
    const failure = errorText(error);
    if (parsed.json) {
      options.stdout.write(
        `${JSON.stringify({ ok: false, command: parsed.command, error: failure })}\n`,
      );
    } else {
      options.stderr.write(`${failure.code}: ${failure.message}\n`);
    }
    return error instanceof UsageError ? 2 : 1;
  }
}

/** A local installation identity read without creating one. */
export async function readLocalHostId(
  stateDirectory: string,
): Promise<string | null> {
  try {
    const handle = await open(
      join(stateDirectory, 'installation-id'),
      constants.O_RDONLY,
    );
    try {
      const buffer = Buffer.alloc(64);
      const { bytesRead } = await handle.read(buffer, 0, buffer.length, 0);
      const text = buffer.subarray(0, bytesRead).toString('utf8').trim();
      return /^[0-9a-f]{32}$/.test(text) ? text : null;
    } finally {
      await handle.close().catch(() => undefined);
    }
  } catch {
    return null;
  }
}
