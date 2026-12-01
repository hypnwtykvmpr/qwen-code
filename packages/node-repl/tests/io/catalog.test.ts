/**
 * @license
 * Copyright 2026 Qwen Team
 * SPDX-License-Identifier: Apache-2.0
 */

/**
 * ACCEPTANCE ART-01/ART-06: the standalone read-only artifact catalog/export
 * command.
 *
 * Every case drives the real command entry point against a state directory and
 * asserts what a caller reads back. No broker, kernel or worker is started, and
 * a before/after snapshot proves the command never writes the state directory.
 */

import { createHash } from 'node:crypto';
import {
  existsSync,
  mkdirSync,
  mkdtempSync,
  readFileSync,
  readdirSync,
  rmSync,
  statSync,
  writeFileSync,
} from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { afterEach, describe, expect, it } from 'vitest';

import { readLocalHostId, runCatalogCli } from '../../src/io/catalog-cli.js';

const HOST = 'a'.repeat(32);
const OTHER_HOST = 'b'.repeat(32);
const ARTIFACT = '0123456789abcdef0123456789abcdef';
const BYTES = Buffer.from('hello artifact\n', 'utf8');
const DIGEST = createHash('sha256').update(BYTES).digest('hex');
const roots: string[] = [];

afterEach(() => {
  for (const root of roots.splice(0))
    rmSync(root, { recursive: true, force: true });
});

function stateDirectory(): string {
  const root = mkdtempSync(path.join(os.tmpdir(), 'io-catalog-'));
  roots.push(root);
  mkdirSync(path.join(root, 'artifacts'), { recursive: true });
  writeFileSync(path.join(root, 'installation-id'), HOST);
  return root;
}

function manifest(overrides: Record<string, unknown> = {}) {
  return {
    schemaVersion: 1,
    artifactId: ARTIFACT,
    installationId: HOST,
    hostId: HOST,
    producer: {
      brokerInstance: 'broker',
      workerIncarnation: null,
      backend: 'rust',
      version: '0.26.0',
    },
    origin: {
      kind: 'operation',
      operationId: `op.${'c'.repeat(32)}`,
      name: 'stdout',
      requestId: `r1.1700000000000.${'d'.repeat(32)}`,
      owner: {
        hostId: HOST,
        brokerInstance: 'broker',
        sessionId: 's-00000000-0000-7000-8000-000000000000',
        generation: 1,
      },
      workerIncarnation: null,
      streamNumber: 1,
      direction: 'out',
    },
    byteRange: { start: 0, end: BYTES.length },
    state: 'complete',
    digest: { algorithm: 'sha-256', hex: DIGEST },
    mediaType: 'application/octet-stream',
    createdAt: '2026-01-01T00:00:00.000Z',
    operationTerminalAt: 1767225600000,
    finalizedAt: 1767225600000,
    reconciledAt: null,
    retentionDeadline: 1767225600000,
    expiresAt: '2026-01-02T00:00:00.000Z',
    releasedAt: null,
    cleanup: { scope: 'job', complete: true },
    data: { file: `${ARTIFACT}.bin`, reservedBytes: BYTES.length },
    partialFile: null,
    ...overrides,
  };
}

function plant(
  root: string,
  overrides: Record<string, unknown> = {},
  bytes: Buffer = BYTES,
): void {
  writeFileSync(path.join(root, 'artifacts', `${ARTIFACT}.bin`), bytes);
  writeFileSync(
    path.join(root, 'artifacts', `${ARTIFACT}.manifest.json`),
    `${JSON.stringify(manifest(overrides))}\n`,
  );
}

async function run(root: string, args: readonly string[]) {
  let out = '';
  let err = '';
  const code = await runCatalogCli([...args, '--state-dir', root], {
    stateDirectory: root,
    localHostId: await readLocalHostId(root),
    stdout: { write: (text: string) => (out += text) },
    stderr: { write: (text: string) => (err += text) },
  });
  return { code, out, err };
}

function json(text: string): Record<string, unknown> {
  return JSON.parse(text) as Record<string, unknown>;
}

/** Every file under the directory with its bytes and mtime. */
function snapshot(root: string): Array<[string, string, number]> {
  const rows: Array<[string, string, number]> = [];
  const walk = (directory: string, prefix: string) => {
    for (const entry of readdirSync(directory, { withFileTypes: true })) {
      const rel = prefix.length === 0 ? entry.name : `${prefix}/${entry.name}`;
      const absolute = path.join(directory, entry.name);
      if (entry.isDirectory()) walk(absolute, rel);
      else if (entry.isFile())
        rows.push([
          rel,
          createHash('sha256').update(readFileSync(absolute)).digest('hex'),
          statSync(absolute).mtimeMs,
        ]);
    }
  };
  walk(root, '');
  return rows.sort((left, right) => left[0].localeCompare(right[0]));
}

describe('ART-01.1 generation-independent artifact receipts', () => {
  it('lists and shows a completed artifact from manifests alone', async () => {
    const root = stateDirectory();
    plant(root);

    const listed = await run(root, ['list', '--json']);
    expect(listed.code).toBe(0);
    const page = json(listed.out);
    expect(page['ok']).toBe(true);
    expect(page['artifacts']).toHaveLength(1);
    const receipt = (page['artifacts'] as Array<Record<string, unknown>>)[0]!;
    expect(receipt).toMatchObject({
      artifactId: ARTIFACT,
      state: 'complete',
      hostId: HOST,
      installationId: HOST,
      byteRange: { start: 0, end: BYTES.length },
      digest: { algorithm: 'sha-256', hex: DIGEST },
      expiresAt: '2026-01-02T00:00:00.000Z',
      hostMatch: true,
    });
    expect(receipt['origin']).toMatchObject({
      kind: 'operation',
      name: 'stdout',
    });

    const shown = await run(root, ['show', '--artifact', ARTIFACT, '--json']);
    expect(shown.code).toBe(0);
    const body = json(shown.out);
    expect(body['data']).toMatchObject({
      present: true,
      size: BYTES.length,
    });
    expect((body['artifact'] as Record<string, unknown>)['artifactId']).toBe(
      ARTIFACT,
    );
  });

  it('quarantines a manifest whose schema version it does not understand', async () => {
    const root = stateDirectory();
    plant(root, { schemaVersion: 2 });

    const listed = await run(root, ['list', '--json']);
    expect(listed.code).toBe(0);
    const page = json(listed.out);
    expect(page['artifacts']).toEqual([]);
    expect(page['quarantined']).toEqual([
      {
        artifactId: ARTIFACT,
        reason: expect.stringContaining('schema version'),
      },
    ]);

    const shown = await run(root, ['show', '--artifact', ARTIFACT, '--json']);
    expect(shown.code).toBe(1);
    expect(json(shown.out)['error']).toMatchObject({
      code: 'ARTIFACT_NOT_FOUND',
    });
  });

  it('never writes the state directory, including when it has no catalog', async () => {
    const root = stateDirectory();
    plant(root);
    const before = snapshot(root);
    await run(root, ['list', '--json']);
    await run(root, ['show', '--artifact', ARTIFACT]);
    await run(root, ['read', '--artifact', ARTIFACT]);
    expect(snapshot(root)).toEqual(before);

    const empty = mkdtempSync(path.join(os.tmpdir(), 'io-catalog-empty-'));
    roots.push(empty);
    const missingBefore = readdirSync(empty);
    const listed = await run(empty, ['list', '--json']);
    expect(listed.code).toBe(0);
    expect(readdirSync(empty)).toEqual(missingBefore);
    expect(existsSync(path.join(empty, 'artifacts'))).toBe(false);
    expect(existsSync(path.join(empty, 'installation-id'))).toBe(false);
  });
});

describe('ART-06.1 retention, export and the rollback catalog', () => {
  it('works after rollback: lists, previews and exports without a broker', async () => {
    const root = stateDirectory();
    plant(root);
    const sink = path.join(
      mkdtempSync(path.join(os.tmpdir(), 'io-catalog-sink-')),
      'copy.bin',
    );
    roots.push(path.dirname(sink));

    const preview = await run(root, [
      'read',
      '--artifact',
      ARTIFACT,
      '--offset',
      '6',
      '--max-bytes',
      '8',
      '--json',
    ]);
    expect(preview.code).toBe(0);
    expect(json(preview.out)).toMatchObject({
      offset: 6,
      bytes: 8,
      decoder: 'utf-8',
      encoding: 'utf8',
      data: 'artifact',
    });

    const exported = await run(root, [
      'export',
      '--artifact',
      ARTIFACT,
      '--destination',
      sink,
      '--json',
    ]);
    expect(exported.code).toBe(0);
    expect(json(exported.out)).toMatchObject({
      bytes: BYTES.length,
      digest: { algorithm: 'sha-256', hex: DIGEST },
    });
    expect(createHash('sha256').update(readFileSync(sink)).digest('hex')).toBe(
      DIGEST,
    );
  });

  it('refuses a destination inside the state directory', async () => {
    const root = stateDirectory();
    plant(root);
    const target = path.join(root, 'artifacts', 'user-sink.bin');

    const refused = await run(root, [
      'export',
      '--artifact',
      ARTIFACT,
      '--destination',
      target,
      '--json',
    ]);
    expect(refused.code).toBe(1);
    expect(json(refused.out)['error']).toMatchObject({
      code: 'ARGUMENT_INVALID',
    });
    expect(existsSync(target)).toBe(false);
  });

  it('refuses an expired or released receipt on read and export', async () => {
    const root = stateDirectory();
    plant(root, { state: 'expired' });
    const expired = await run(root, ['read', '--artifact', ARTIFACT, '--json']);
    expect(expired.code).toBe(1);
    expect(json(expired.out)['error']).toMatchObject({
      code: 'ARTIFACT_EXPIRED',
    });

    plant(root, { state: 'released', releasedAt: '2026-01-01T00:30:00.000Z' });
    const released = await run(root, [
      'read',
      '--artifact',
      ARTIFACT,
      '--json',
    ]);
    expect(released.code).toBe(1);
    expect(json(released.out)['error']).toMatchObject({
      code: 'ARTIFACT_RELEASED',
    });
    const shown = await run(root, ['show', '--artifact', ARTIFACT, '--json']);
    expect(shown.code).toBe(0);
  });

  it('reports a foreign host instead of opening its paths', async () => {
    const root = stateDirectory();
    plant(root, { hostId: OTHER_HOST, installationId: OTHER_HOST });

    const listed = await run(root, ['list', '--json']);
    expect(listed.code).toBe(0);
    expect(
      (json(listed.out)['artifacts'] as Array<Record<string, unknown>>)[0]![
        'hostMatch'
      ],
    ).toBe(false);

    const shown = await run(root, ['show', '--artifact', ARTIFACT, '--json']);
    expect(shown.code).toBe(1);
    const error = json(shown.out)['error'] as Record<string, unknown>;
    expect(error).toMatchObject({ code: 'ARTIFACT_NOT_FOUND' });
    expect(String(error['message'])).toContain(OTHER_HOST);
    expect(String(error['message'])).toContain(HOST);
  });

  it('returns raw bytes and rejects an unsupported preview decoder', async () => {
    const root = stateDirectory();
    plant(root);

    const raw = await run(root, [
      'read',
      '--artifact',
      ARTIFACT,
      '--decoder',
      'bytes',
      '--json',
    ]);
    expect(raw.code).toBe(0);
    expect(json(raw.out)).toMatchObject({
      encoding: 'base64',
      data: BYTES.toString('base64'),
    });

    const refused = await run(root, [
      'read',
      '--artifact',
      ARTIFACT,
      '--decoder',
      'system-codepage',
      '--json',
    ]);
    expect(refused.code).toBe(1);
    expect(json(refused.out)['error']).toMatchObject({
      code: 'CAPABILITY_UNAVAILABLE',
    });
  });
});
