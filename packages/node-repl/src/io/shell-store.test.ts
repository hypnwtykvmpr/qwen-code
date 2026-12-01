/**
 * @license
 * Copyright 2026 Qwen Team
 * SPDX-License-Identifier: Apache-2.0
 */

import { createHash } from 'node:crypto';
import {
  lstat,
  mkdir,
  mkdtemp,
  readFile,
  rename,
  rm,
  stat,
  symlink,
  unlink,
  writeFile,
} from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { basename, join } from 'node:path';

import { afterEach, describe, expect, it } from 'vitest';

import { ArtifactQuota } from './artifacts/quota.js';
import type { CleanupFacts } from './process-contract.js';
import {
  DurableShellStore,
  SHELL_STORE_MANIFEST_FILE,
  SHELL_STORE_METADATA_RESERVE_BYTES,
  type ShellStoreReserveInput,
  type ShellStoreScript,
} from './shell-store.js';
import type { Owner } from './types.js';

const owner: Owner = {
  hostId: 'host-a',
  brokerInstance: 'broker-a',
  sessionId: 's-00000000-0000-7000-8000-000000000000',
  generation: 1,
};
const otherOwner: Owner = {
  ...owner,
  sessionId: 's-00000000-0000-7000-8000-000000000001',
};
const directories: string[] = [];
const proved: CleanupFacts = {
  scope: 'job',
  complete: true,
  certainty: 'proved',
  pending: [],
};
const unproved: CleanupFacts = {
  scope: 'job',
  complete: false,
  certainty: 'uncertain',
  pending: ['child'],
};
const cleanupProof = { scriptAbsent: true, processCleanup: proved } as const;
const neverProof = { scriptAbsent: true, neverDispatched: true } as const;

afterEach(async () => {
  for (const directory of directories.splice(0)) {
    await rm(directory, { recursive: true, force: true }).catch(
      () => undefined,
    );
  }
});

async function base(): Promise<string> {
  const directory = await mkdtemp(join(tmpdir(), 'shell-store-'));
  directories.push(directory);
  return directory;
}

function quota(
  installationBytes = 1_000_000,
  operationBytes = 500_000,
): ArtifactQuota {
  return new ArtifactQuota({ installationBytes, operationBytes });
}

function scriptFor(
  content: string,
  extension: ShellStoreScript['extension'] = '.sh',
): ShellStoreScript {
  return {
    bytes: Buffer.byteLength(content),
    sha256: createHash('sha256').update(content).digest('hex'),
    extension,
  };
}

function input(
  operationId: string,
  content = 'echo ok',
  overrides: Partial<ShellStoreReserveInput> = {},
): ShellStoreReserveInput {
  return {
    owner,
    operationId,
    requestId: `r1.1760000000000.${createHash('sha256').update(operationId).digest('hex').slice(0, 32)}`,
    script: scriptFor(content),
    ...overrides,
  };
}

function plannedFile(
  operationId: string,
  extension: ShellStoreScript['extension'] = '.sh',
): string {
  return `shell-${createHash('sha256').update(operationId).digest('hex').slice(0, 32)}${extension}`;
}

async function openStore(
  directory: string,
  value = quota(),
  maxRecords = 8,
): Promise<DurableShellStore> {
  return DurableShellStore.open({ directory, quota: value, maxRecords });
}

describe('durable shell store', () => {
  it('reserves purely and derives the stable directory from the operation id', async () => {
    const directory = await base();
    const value = quota();
    const store = await openStore(directory, value);
    const expected = store.directoryFor('op-1');
    const first = store.reserve(input('op-1'));
    expect(first.ok).toBe(true);
    if (!first.ok) return;
    expect(first.value.directory).toBe(expected);
    expect(store.directoryFor('op-1')).toBe(expected);
    expect(store.pending()).toEqual([
      expect.objectContaining({
        operationId: 'op-1',
        directory: expected,
        reason: 'reserved',
      }),
    ]);
    await expect(stat(expected)).rejects.toMatchObject({ code: 'ENOENT' });
    expect(value.used()).toBe(
      Buffer.byteLength('echo ok') + SHELL_STORE_METADATA_RESERVE_BYTES,
    );

    expect(store.reserve(input('op-1'))).toMatchObject({
      ok: false,
      error: { code: 'REQUEST_CONFLICT' },
    });
    expect(
      store.reserve(input('op-1', 'echo ok', { owner: otherOwner })),
    ).toMatchObject({
      ok: false,
      error: { code: 'REQUEST_CONFLICT' },
    });
    expect(
      store.reserve(
        input('op-bad-sha', 'x', {
          script: { bytes: 1, sha256: 'x', extension: '.sh' },
        }),
      ),
    ).toMatchObject({ ok: false, error: { code: 'ARGUMENT_INVALID' } });
    expect(
      store.reserve(
        input('op-bad-ext', 'x', {
          script: { ...scriptFor('x'), extension: '.exe' as '.sh' },
        }),
      ),
    ).toMatchObject({ ok: false, error: { code: 'ARGUMENT_INVALID' } });
  });

  it('charges a bounded record cap and refuses duplicate identities', async () => {
    const directory = await base();
    const value = quota();
    const store = await openStore(directory, value, 1);
    expect(store.reserve(input('op-1')).ok).toBe(true);
    expect(store.reserve(input('op-2'))).toMatchObject({
      ok: false,
      error: { code: 'CAPACITY_EXCEEDED', dimension: 'shell-store.records' },
    });
  });

  it('writes the manifest before any script and is idempotent', async () => {
    const directory = await base();
    const value = quota();
    const store = await openStore(directory, value);
    const reserved = store.reserve(input('op-1'));
    if (!reserved.ok) throw reserved.error;
    const used = value.used();
    const prepared = await reserved.value.prepare();
    expect(prepared).toMatchObject({ ok: true });
    expect(value.used()).toBe(used);
    const manifest = JSON.parse(
      await readFile(
        join(reserved.value.directory, SHELL_STORE_MANIFEST_FILE),
        'utf8',
      ),
    );
    expect(manifest).toMatchObject({
      schemaVersion: 1,
      kind: 'shell-script',
      operationId: 'op-1',
      directory: expect.stringMatching(/^op-[0-9a-f]{32}$/),
      script: {
        file: plannedFile('op-1'),
        bytes: Buffer.byteLength('echo ok'),
        extension: '.sh',
      },
    });
    await expect(
      stat(join(reserved.value.directory, plannedFile('op-1'))),
    ).rejects.toMatchObject({ code: 'ENOENT' });
    expect(await reserved.value.prepare()).toMatchObject({ ok: true });
    expect(reserved.value.rollbackUnsubmitted()).toMatchObject({
      ok: false,
      error: { code: 'OPERATION_TERMINAL' },
    });
    if (process.platform !== 'win32') {
      expect((await stat(reserved.value.directory)).mode & 0o077).toBe(0);
    }
  });

  it('rolls back only before prepare and releases the reservation once', async () => {
    const directory = await base();
    const value = quota();
    const store = await openStore(directory, value);
    const reserved = store.reserve(input('op-1'));
    if (!reserved.ok) throw reserved.error;
    expect(value.used()).toBeGreaterThan(0);
    expect(reserved.value.rollbackUnsubmitted()).toMatchObject({ ok: true });
    expect(value.used()).toBe(0);
    expect(store.pending()).toEqual([]);
    expect(await reserved.value.prepare()).toMatchObject({
      ok: false,
      error: { code: 'OPERATION_TERMINAL' },
    });
    expect(store.reserve(input('op-1')).ok).toBe(true);
  });

  it('cleans up only with cleanup proof, absent script, exact manifest and no unexpected files', async () => {
    const directory = await base();
    const value = quota();
    const store = await openStore(directory, value);
    const reserved = store.reserve(input('op-1'));
    if (!reserved.ok) throw reserved.error;
    if (!(await reserved.value.prepare()).ok) throw new Error('prepare failed');
    const used = value.used();

    expect(
      await reserved.value.cleanup({
        scriptAbsent: true,
        processCleanup: unproved,
      }),
    ).toEqual({
      complete: false,
      pending: ['process-cleanup'],
    });
    expect(value.used()).toBe(used);
    const scriptPath = join(reserved.value.directory, plannedFile('op-1'));
    await writeFile(scriptPath, 'echo ok');
    expect(await reserved.value.cleanup(cleanupProof)).toEqual({
      complete: false,
      pending: ['script-present'],
    });
    expect(await readFile(scriptPath, 'utf8')).toBe('echo ok');
    await unlink(scriptPath);
    await writeFile(join(reserved.value.directory, 'unexpected.txt'), 'x');
    expect((await reserved.value.cleanup(cleanupProof)).pending).toContain(
      'unexpected:unexpected.txt',
    );
    await unlink(join(reserved.value.directory, 'unexpected.txt'));

    expect(await reserved.value.cleanup(cleanupProof)).toEqual({
      complete: true,
      pending: [],
    });
    expect(value.used()).toBe(0);
    await expect(stat(reserved.value.directory)).rejects.toMatchObject({
      code: 'ENOENT',
    });
    expect(await reserved.value.cleanup(cleanupProof)).toEqual({
      complete: true,
      pending: [],
    });
    expect(value.used()).toBe(0);
  });

  it('never removes an adopted directory it did not create', async () => {
    const directory = await base();
    const value = quota();
    const store = await openStore(directory, value);
    const reserved = store.reserve(input('op-1'));
    if (!reserved.ok) throw reserved.error;
    await mkdir(reserved.value.directory);
    expect(await reserved.value.prepare()).toMatchObject({ ok: true });
    expect(await reserved.value.cleanup(cleanupProof)).toEqual({
      complete: true,
      pending: [],
    });
    expect(value.used()).toBe(0);
    expect((await stat(reserved.value.directory)).isDirectory()).toBe(true);
    const nextQuota = quota();
    const next = await openStore(directory, nextQuota);
    expect(next.pending()).toEqual([]);
    expect(nextQuota.used()).toBe(0);
    expect(next.reserve(input('op-2')).ok).toBe(true);
  });

  it('releases a reserved lease without touching a foreign directory', async () => {
    const directory = await base();
    const value = quota();
    const store = await openStore(directory, value);
    const reserved = store.reserve(input('op-1'));
    if (!reserved.ok) throw reserved.error;
    await mkdir(reserved.value.directory);
    await writeFile(join(reserved.value.directory, 'foreign.txt'), 'x');
    expect(await reserved.value.cleanup(neverProof)).toEqual({
      complete: true,
      pending: [],
    });
    expect(value.used()).toBe(0);
    expect(
      await readFile(join(reserved.value.directory, 'foreign.txt'), 'utf8'),
    ).toBe('x');
  });

  it('releases a never-dispatched reservation without filesystem effects', async () => {
    const directory = await base();
    const value = quota();
    const store = await openStore(directory, value);
    const reserved = store.reserve(input('op-1'));
    if (!reserved.ok) throw reserved.error;
    expect(await reserved.value.cleanup(neverProof)).toEqual({
      complete: true,
      pending: [],
    });
    expect(value.used()).toBe(0);
    await expect(stat(reserved.value.directory)).rejects.toMatchObject({
      code: 'ENOENT',
    });
    expect(value.used()).toBe(0);
  });

  it('shares one quota across competing reservations and releases only once', async () => {
    const directory = await base();
    const reservedBytes =
      Buffer.byteLength('echo ok') + SHELL_STORE_METADATA_RESERVE_BYTES;
    const value = quota(reservedBytes, reservedBytes);
    const store = await openStore(directory, value);
    const first = store.reserve(input('op-1'));
    expect(first.ok).toBe(true);
    expect(store.reserve(input('op-2'))).toMatchObject({
      ok: false,
      error: { code: 'ARTIFACT_QUOTA_EXCEEDED' },
    });
    if (!first.ok) return;
    expect(await first.value.cleanup(neverProof)).toEqual({
      complete: true,
      pending: [],
    });
    expect(value.used()).toBe(0);
    expect(store.reserve(input('op-2')).ok).toBe(true);
  });

  it('recovers pending ownership, recharges actual or reserved bytes and blocks duplicates', async () => {
    const directory = await base();
    const value = quota();
    const store = await openStore(directory, value);
    const reserved = store.reserve(input('op-1', 'echo recovered'));
    if (!reserved.ok) throw reserved.error;
    if (!(await reserved.value.prepare()).ok) throw new Error('prepare failed');
    const scriptPath = join(reserved.value.directory, plannedFile('op-1'));
    await writeFile(scriptPath, 'echo recovered');
    const reservedCharge = value.used();

    const recoveredQuota = quota();
    const recovered = await openStore(directory, recoveredQuota);
    expect(recoveredQuota.used()).toBeGreaterThanOrEqual(reservedCharge);
    expect(recovered.pending()).toEqual([
      expect.objectContaining({
        operationId: 'op-1',
        reason: 'recovered-prepared',
      }),
    ]);
    expect(recovered.reserve(input('op-1'))).toMatchObject({
      ok: false,
      error: { code: 'REQUEST_CONFLICT' },
    });
    const recoveredUsed = recoveredQuota.used();
    expect(recovered.reserve(input('op-2')).ok).toBe(true);

    const twice = quota();
    const reopened = await openStore(directory, twice);
    expect(twice.used()).toBe(recoveredUsed);
    expect(reopened.pending()).toHaveLength(1);
  });

  it('blocks fresh reservations when recovery evidence is invalid or identity changed', async () => {
    const directory = await base();
    const value = quota();
    const store = await openStore(directory, value);
    const reserved = store.reserve(input('op-1'));
    if (!reserved.ok) throw reserved.error;
    if (!(await reserved.value.prepare()).ok) throw new Error('prepare failed');
    const manifestPath = join(
      reserved.value.directory,
      SHELL_STORE_MANIFEST_FILE,
    );
    await writeFile(manifestPath, '{"partial":');

    const alteredQuota = quota();
    const altered = await openStore(directory, alteredQuota);
    expect(
      altered.pending().some((entry) => entry.reason === 'manifest-corrupt'),
    ).toBe(true);
    expect(altered.reserve(input('op-2'))).toMatchObject({
      ok: false,
      error: { code: 'BACKEND_UNAVAILABLE' },
    });
    expect(alteredQuota.used()).toBeGreaterThan(0);
    expect(alteredQuota.reserve(1, 'unrelated-output')).toMatchObject({
      ok: false,
      error: {
        code: 'ARTIFACT_QUOTA_EXCEEDED',
        dimension: 'artifacts.perInstallationBytes',
      },
    });
  });

  it('rejects a symlinked store entry without following it', async () => {
    const directory = await base();
    const value = quota();
    const store = await openStore(directory, value);
    const reserved = store.reserve(input('op-1'));
    if (!reserved.ok) throw reserved.error;
    if (!(await reserved.value.prepare()).ok) throw new Error('prepare failed');
    const outside = join(directory, 'outside');
    await mkdir(outside);
    await rm(reserved.value.directory, { recursive: true, force: true });
    await symlink(
      outside,
      reserved.value.directory,
      process.platform === 'win32' ? 'junction' : 'dir',
    );
    const blockedQuota = quota();
    const blocked = await openStore(directory, blockedQuota);
    expect(
      blocked.pending().some((entry) => entry.reason === 'symlink-rejected'),
    ).toBe(true);
    expect(blocked.reserve(input('op-2'))).toMatchObject({
      ok: false,
      error: { code: 'BACKEND_UNAVAILABLE' },
    });
  });

  it('retries a failed prepare without losing the reservation', async () => {
    const directory = await base();
    const value = quota();
    const store = await openStore(directory, value);
    const reserved = store.reserve(input('op-1'));
    if (!reserved.ok) throw reserved.error;
    await writeFile(reserved.value.directory, 'not a directory');
    expect(await reserved.value.prepare()).toMatchObject({
      ok: false,
      error: { code: 'REQUEST_CONFLICT' },
    });
    expect(value.used()).toBeGreaterThan(0);
    await unlink(reserved.value.directory);
    expect(await reserved.value.prepare()).toMatchObject({ ok: true });
    expect(await reserved.value.cleanup(neverProof)).toEqual({
      complete: true,
      pending: [],
    });
    expect(value.used()).toBe(0);
  });

  it('retries incomplete cleanup after the exact evidence is restored', async () => {
    const directory = await base();
    const value = quota();
    const store = await openStore(directory, value);
    const reserved = store.reserve(input('op-1'));
    if (!reserved.ok) throw reserved.error;
    if (!(await reserved.value.prepare()).ok) throw new Error('prepare failed');
    const manifestPath = join(
      reserved.value.directory,
      SHELL_STORE_MANIFEST_FILE,
    );
    const original = await readFile(manifestPath, 'utf8');
    await writeFile(manifestPath, '{"tampered":');
    expect((await reserved.value.cleanup(cleanupProof)).pending).toContain(
      'manifest-corrupt',
    );
    expect(value.used()).toBeGreaterThan(0);
    await writeFile(manifestPath, original);
    expect(await reserved.value.cleanup(cleanupProof)).toEqual({
      complete: true,
      pending: [],
    });
    expect(value.used()).toBe(0);
  });

  it('does not release ownership when the directory identity changed', async () => {
    const directory = await base();
    const value = quota();
    const store = await openStore(directory, value);
    const reserved = store.reserve(input('op-1'));
    if (!reserved.ok) throw reserved.error;
    if (!(await reserved.value.prepare()).ok) throw new Error('prepare failed');
    const moved = `${reserved.value.directory}-moved`;
    await rename(reserved.value.directory, moved);
    await mkdir(reserved.value.directory);
    const manifest = await readFile(
      join(moved, SHELL_STORE_MANIFEST_FILE),
      'utf8',
    );
    await writeFile(
      join(reserved.value.directory, SHELL_STORE_MANIFEST_FILE),
      manifest,
    );
    const alteredQuota = quota();
    const altered = await openStore(directory, alteredQuota);
    expect(
      altered
        .pending()
        .some((entry) => entry.reason === 'ownership-incomplete'),
    ).toBe(true);
    expect(altered.reserve(input('op-2'))).toMatchObject({
      ok: false,
      error: { code: 'BACKEND_UNAVAILABLE' },
    });
    expect(alteredQuota.used()).toBeGreaterThan(0);
  });

  it('rejects an altered script size at recovery without deleting it', async () => {
    const directory = await base();
    const value = quota();
    const store = await openStore(directory, value);
    const reserved = store.reserve(input('op-1'));
    if (!reserved.ok) throw reserved.error;
    if (!(await reserved.value.prepare()).ok) throw new Error('prepare failed');
    const scriptPath = join(reserved.value.directory, plannedFile('op-1'));
    await writeFile(scriptPath, 'wrong size');
    const alteredQuota = quota();
    const altered = await openStore(directory, alteredQuota);
    expect(
      altered
        .pending()
        .some((entry) => entry.reason === 'ownership-incomplete'),
    ).toBe(true);
    expect(altered.reserve(input('op-2'))).toMatchObject({
      ok: false,
      error: { code: 'BACKEND_UNAVAILABLE' },
    });
    expect(await readFile(scriptPath, 'utf8')).toBe('wrong size');
  });

  it('fences prepare after cleanup and refuses a missing manifest retry', async () => {
    const directory = await base();
    const value = quota();
    const store = await openStore(directory, value);
    const reserved = store.reserve(input('op-1'));
    if (!reserved.ok) throw reserved.error;
    expect(await reserved.value.cleanup(neverProof)).toEqual({
      complete: true,
      pending: [],
    });
    expect(await reserved.value.prepare()).toMatchObject({
      ok: false,
      error: { code: 'OPERATION_TERMINAL' },
    });
    expect(value.used()).toBe(0);

    const second = store.reserve(input('op-2'));
    if (!second.ok) throw second.error;
    if (!(await second.value.prepare()).ok) throw new Error('prepare failed');
    const manifestPath = join(
      second.value.directory,
      SHELL_STORE_MANIFEST_FILE,
    );
    const original = await readFile(manifestPath, 'utf8');
    await unlink(manifestPath);
    expect(await second.value.cleanup(cleanupProof)).toEqual({
      complete: true,
      pending: [],
    });
    expect(value.used()).toBe(0);
    await expect(stat(second.value.directory)).rejects.toMatchObject({
      code: 'ENOENT',
    });
    void original;
  });

  it('rejects a same-size altered script at recovery', async () => {
    const directory = await base();
    const value = quota();
    const store = await openStore(directory, value);
    const reserved = store.reserve(input('op-1'));
    if (!reserved.ok) throw reserved.error;
    if (!(await reserved.value.prepare()).ok) throw new Error('prepare failed');
    const scriptPath = join(reserved.value.directory, plannedFile('op-1'));
    await writeFile(scriptPath, 'echo XX');
    const alteredQuota = quota();
    const altered = await openStore(directory, alteredQuota);
    expect(
      altered
        .pending()
        .some((entry) => entry.reason === 'ownership-incomplete'),
    ).toBe(true);
    expect(await readFile(scriptPath, 'utf8')).toBe('echo XX');
  });

  it('refuses to delete a manifest replacement with identical content', async () => {
    const directory = await base();
    const value = quota();
    const store = await openStore(directory, value);
    const reserved = store.reserve(input('op-1'));
    if (!reserved.ok) throw reserved.error;
    if (!(await reserved.value.prepare()).ok) throw new Error('prepare failed');
    const manifestPath = join(
      reserved.value.directory,
      SHELL_STORE_MANIFEST_FILE,
    );
    const body = await readFile(manifestPath, 'utf8');
    const replacement = join(reserved.value.directory, 'replacement.tmp');
    await writeFile(replacement, body);
    await rename(replacement, manifestPath);
    expect(await reserved.value.cleanup(cleanupProof)).toEqual({
      complete: false,
      pending: ['manifest-identity-changed'],
    });
    expect(await readFile(manifestPath, 'utf8')).toBe(body);
    expect(value.used()).toBeGreaterThan(0);
  });

  it('streams the digest when adopting a large retained script', async () => {
    const directory = await base();
    const value = quota(20_000_000, 20_000_000);
    const store = await openStore(directory, value);
    const content = 'x'.repeat(8 * 1024 * 1024 + 1);
    const planned = input('op-large', content);
    const leaseDirectory = store.directoryFor('op-large');
    await mkdir(leaseDirectory);
    const directoryStat = await lstat(leaseDirectory);
    const manifest = {
      schemaVersion: 1,
      kind: 'shell-script',
      owner: planned.owner,
      operationId: planned.operationId,
      requestId: planned.requestId,
      directory: basename(leaseDirectory),
      directoryIdentity: {
        dev: directoryStat.dev,
        ino: directoryStat.ino,
        birthtimeMs: directoryStat.birthtimeMs,
      },
      script: {
        file: plannedFile('op-large'),
        bytes: planned.script.bytes,
        sha256: planned.script.sha256,
        extension: planned.script.extension,
      },
      reservedBytes: planned.script.bytes + SHELL_STORE_METADATA_RESERVE_BYTES,
      metadataReserveBytes: SHELL_STORE_METADATA_RESERVE_BYTES,
    };
    await writeFile(
      join(leaseDirectory, SHELL_STORE_MANIFEST_FILE),
      `${JSON.stringify(manifest)}\n`,
    );
    await writeFile(join(leaseDirectory, plannedFile('op-large')), content);
    const reserved = store.reserve(planned);
    if (!reserved.ok) throw reserved.error;
    expect(await reserved.value.prepare()).toMatchObject({ ok: true });
    expect(await reserved.value.cleanup(cleanupProof)).toEqual({
      complete: false,
      pending: ['script-present'],
    });
    await unlink(join(leaseDirectory, plannedFile('op-large')));
    expect(await reserved.value.cleanup(cleanupProof)).toEqual({
      complete: true,
      pending: [],
    });
    expect(value.used()).toBe(0);
  });

  it('reports partial prepare honestly and does not delete foreign evidence', async () => {
    const directory = await base();
    const value = quota();
    const store = await openStore(directory, value);
    const reserved = store.reserve(input('op-1'));
    if (!reserved.ok) throw reserved.error;
    await mkdir(reserved.value.directory);
    await writeFile(
      join(reserved.value.directory, SHELL_STORE_MANIFEST_FILE),
      '{"partial":',
    );
    expect(await reserved.value.prepare()).toMatchObject({
      ok: false,
      error: { code: 'REQUEST_CONFLICT' },
    });
    const outcome = await reserved.value.cleanup(neverProof);
    expect(outcome.complete).toBe(false);
    expect(outcome.pending).toContain('manifest-identity-unknown');
    expect(
      await readFile(
        join(reserved.value.directory, SHELL_STORE_MANIFEST_FILE),
        'utf8',
      ),
    ).toBe('{"partial":');
    expect(value.used()).toBeGreaterThan(0);
  });
});
