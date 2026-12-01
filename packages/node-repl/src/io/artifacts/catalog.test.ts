import { mkdtemp, mkdir, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';

import { afterEach, describe, expect, it } from 'vitest';

import type { ArtifactManifest } from '../types.js';
import { createDefaultLimits } from '../limits.js';
import { ArtifactCatalog } from './catalog.js';
import { ArtifactQuota } from './quota.js';
import { openManagedRoot } from './paths.js';

const directories: string[] = [];

afterEach(async () => {
  for (const directory of directories.splice(0)) {
    await rm(directory, { recursive: true, force: true }).catch(
      () => undefined,
    );
  }
});

async function directory(): Promise<string> {
  const path = await mkdtemp(join(tmpdir(), 'node-repl-catalog-'));
  directories.push(path);
  return path;
}

const artifactId = 'b'.repeat(32);

function manifest(): ArtifactManifest {
  return {
    schemaVersion: 1,
    artifactId,
    installationId: 'installation',
    hostId: 'host',
    producer: {
      brokerInstance: 'broker',
      workerIncarnation: null,
      backend: 'node-reference',
      version: 'test',
    },
    origin: {
      requestId: `r1.1700000000000.${'c'.repeat(32)}`,
      owner: {
        hostId: 'host',
        brokerInstance: 'broker',
        sessionId: 'session',
        generation: 1,
      },
      workerIncarnation: null,
      streamNumber: 1,
      direction: 'out',
      kind: 'operation',
      operationId: 'op',
      name: 'stdout',
    },
    byteRange: { start: 0, end: 4 },
    state: 'complete',
    digest: null,
    mediaType: 'application/octet-stream',
    createdAt: '2026-01-01T00:00:00.000Z',
    operationTerminalAt: 1_000,
    finalizedAt: 1_000,
    reconciledAt: null,
    retentionDeadline: 10_000,
    expiresAt: '1970-01-01T00:00:10.000Z',
    releasedAt: null,
    cleanup: { scope: null, complete: false },
    data: { file: `${artifactId}.bin`, reservedBytes: 4 },
    partialFile: null,
  };
}

async function loadedCatalog(clock: { now: number }) {
  const root = openManagedRoot(await directory());
  await writeFile(
    join(root.directory, `${artifactId}.bin`),
    Buffer.from('data'),
  );
  await writeFile(
    join(root.directory, `${artifactId}.manifest.json`),
    JSON.stringify(manifest()),
  );
  const quota = new ArtifactQuota({
    installationBytes: createDefaultLimits().artifacts.perInstallationBytes,
    operationBytes: createDefaultLimits().artifacts.perOperationBytes,
  });
  const { catalog } = await ArtifactCatalog.load({
    root,
    installationId: 'installation',
    hostId: 'host',
    retentionMs: 10_000,
    readPinMs: 1_000,
    now: () => clock.now,
    maxRecoveryRecords: 100,
    maxActivePins: 64,
    quota,
  });
  return { catalog, quota };
}

describe('artifact catalog pins', () => {
  it('diagnostic snapshot retains overdue charged tombstones and skips unowned or unscheduled expiry', async () => {
    const root = openManagedRoot(await directory());
    const fixtures = [
      { state: 'released', bytes: 0, expiry: 100 },
      { state: 'expired', bytes: 0, expiry: 200 },
      { state: 'released', bytes: 4, expiry: 1_000 },
      { state: 'expired', bytes: 4, expiry: 2_000 },
      { state: 'complete', bytes: 4, expiry: 3_000 },
      { state: 'complete', bytes: 4, expiry: 90_000 },
      { state: 'uncertain', bytes: 4, expiry: null },
    ] as const;
    const ids: string[] = [];
    for (const [index, fixture] of fixtures.entries()) {
      const id = (index + 1).toString(16).repeat(32);
      ids.push(id);
      const base = manifest();
      const row: ArtifactManifest = {
        ...base,
        artifactId: id,
        origin: { ...base.origin, streamNumber: index + 1 },
        state: fixture.state,
        byteRange: { start: 0, end: fixture.bytes },
        data: { file: `${id}.bin`, reservedBytes: fixture.bytes },
        operationTerminalAt: fixture.expiry === null ? null : 1,
        finalizedAt: fixture.expiry === null ? null : 1,
        retentionDeadline: fixture.expiry,
        expiresAt:
          fixture.expiry === null
            ? null
            : new Date(fixture.expiry).toISOString(),
        releasedAt:
          fixture.state === 'released' ? new Date(500).toISOString() : null,
      };
      if (fixture.bytes > 0) {
        await writeFile(
          join(root.directory, `${id}.bin`),
          Buffer.alloc(fixture.bytes),
        );
      }
      await writeFile(
        join(root.directory, `${id}.manifest.json`),
        JSON.stringify(row),
      );
    }
    const quota = new ArtifactQuota({
      installationBytes: 100,
      operationBytes: 100,
    });
    let clockReads = 0;
    const { catalog } = await ArtifactCatalog.load({
      root,
      installationId: 'installation',
      hostId: 'host',
      retentionMs: 10_000,
      readPinMs: 1_000,
      now: () => {
        clockReads += 1;
        return 50_000;
      },
      maxRecoveryRecords: 100,
      maxActivePins: 64,
      quota,
    });
    const readsBefore = clockReads;
    const snapshot = catalog.diagnosticSnapshot();
    expect(snapshot).toEqual({
      artifactCount: 7,
      orphanEvidence: 0,
      oldestExpiresAt: new Date(1_000).toISOString(),
    });
    Object.assign(snapshot, { artifactCount: 0, oldestExpiresAt: null });
    expect(catalog.diagnosticSnapshot().artifactCount).toBe(7);
    expect(catalog.diagnosticSnapshot().oldestExpiresAt).toBe(
      new Date(1_000).toISOString(),
    );
    expect(clockReads).toBe(readsBefore);
    expect(quota.used()).toBe(20);
    expect(catalog.get(ids[2]!)!.manifest.state).toBe('released');
    expect(catalog.get(ids[3]!)!.manifest.state).toBe('expired');
    // Observe the producer's charge retirement without treating state as proof.
    catalog.noteCharge(ids[2]!, 0);
    expect(catalog.diagnosticSnapshot().oldestExpiresAt).toBe(
      new Date(2_000).toISOString(),
    );
    catalog.noteCharge(ids[3]!, 0);
    expect(catalog.diagnosticSnapshot().oldestExpiresAt).toBe(
      new Date(3_000).toISOString(),
    );
    catalog.noteCharge(ids[4]!, 0);
    expect(catalog.diagnosticSnapshot().oldestExpiresAt).toBe(
      new Date(90_000).toISOString(),
    );
    catalog.noteCharge(ids[5]!, 0);
    expect(catalog.diagnosticSnapshot().oldestExpiresAt).toBeNull();
    expect(catalog.diagnosticSnapshot().artifactCount).toBe(7);
  });

  it('serializes atomic updates and never resurrects a released artifact', async () => {
    const { catalog } = await loadedCatalog({ now: 1_000 });
    const original = catalog.get(artifactId)!;
    await Promise.all(
      Array.from({ length: 5 }, (_, index) =>
        catalog.upsert({
          ...original.manifest,
          mediaType: `application/x-fixture-${index}`,
        }),
      ),
    );
    expect(catalog.get(artifactId)!.manifest.mediaType).toBe(
      'application/x-fixture-4',
    );
    expect(catalog.get(artifactId)!.manifest.retentionDeadline).toBe(10_000);
    original.manifest = {
      ...original.manifest,
      state: 'released',
      releasedAt: new Date().toISOString(),
    };
    await catalog.persist(original);
    await catalog.upsert(manifest());
    expect(catalog.get(artifactId)!.manifest.state).toBe('released');
    const { readManifestFile } = await import('./manifest.js');
    expect(
      (await readManifestFile(original.manifestPath, () => {})).state,
    ).toBe('released');
    expect(catalog.pendingIoOrigins()).toHaveLength(0);
  });

  it('preserves the exact pin owner across a durable metadata update', async () => {
    const { catalog } = await loadedCatalog({ now: 1_000 });
    const before = catalog.get(artifactId)!;
    const pin = catalog.acquirePin(artifactId)!;
    await catalog.upsert({
      ...before.manifest,
      cleanup: { scope: 'job', complete: true },
    });
    expect(catalog.get(artifactId)).toBe(before);
    expect(catalog.activePins(artifactId)).toBe(1);
    pin.release();
    expect(catalog.activePins(artifactId)).toBe(0);
    expect(catalog.activePinCount()).toBe(0);
  });

  it('bounds concurrent pins and never drops one by elapsed time', async () => {
    const clock = { now: 1_000 };
    const { catalog } = await loadedCatalog(clock);
    const pins = [];
    for (let index = 0; index < 8; index += 1) {
      const pin = catalog.acquirePin(artifactId);
      expect(pin).not.toBeNull();
      if (pin !== null) {
        pins.push(pin);
      }
    }
    expect(catalog.acquirePin(artifactId)).toBeNull();

    clock.now += 100_000;
    expect(catalog.activePins(artifactId)).toBe(8);
    for (const pin of pins) {
      pin.release();
    }
    expect(catalog.activePins(artifactId)).toBe(0);
    expect(catalog.acquirePin(artifactId)).not.toBeNull();
  });

  it('refuses a pin once deletion owns the record', async () => {
    const clock = { now: 1_000 };
    const { catalog } = await loadedCatalog(clock);
    catalog.markDeleting(artifactId, true);
    expect(catalog.acquirePin(artifactId)).toBeNull();
    catalog.markDeleting(artifactId, false);
    expect(catalog.acquirePin(artifactId)).not.toBeNull();
  });

  it('charges the recovered data size and reports its charge', async () => {
    const clock = { now: 1_000 };
    const { catalog, quota } = await loadedCatalog(clock);
    const record = catalog.get(artifactId);
    expect(record?.chargedBytes).toBe(4);
    expect(quota.used()).toBe(4);
    catalog.noteCharge(artifactId, 0);
    expect(catalog.get(artifactId)?.chargedBytes).toBe(0);
  });

  it('keeps an unreadable manifest and charges its data as evidence', async () => {
    const root = openManagedRoot(await directory());
    const other = 'd'.repeat(32);
    await writeFile(
      join(root.directory, `${other}.bin`),
      Buffer.from('abcdef'),
    );
    await writeFile(
      join(root.directory, `${other}.manifest.json`),
      '{"schemaVersion":99}',
    );
    const quota = new ArtifactQuota({
      installationBytes: 1_000_000,
      operationBytes: 1_000_000,
    });
    const { catalog, report } = await ArtifactCatalog.load({
      root,
      installationId: 'installation',
      hostId: 'host',
      retentionMs: 10_000,
      readPinMs: 1_000,
      now: () => 5_000,
      maxRecoveryRecords: 100,
      maxActivePins: 64,
      quota,
    });
    expect(catalog.all()).toHaveLength(0);
    expect(catalog.orphanEvidence()).toHaveLength(1);
    expect(quota.used()).toBe(6);
    expect(
      report.warnings.some((warning) => warning.includes('unaddressable')),
    ).toBe(true);
    expect(
      await import('node:fs/promises').then((fs) =>
        fs.stat(join(root.directory, `${other}.manifest.json`)),
      ),
    ).toBeTruthy();
    expect(catalog.expiredEvidence(5_000 + 10_000)).toHaveLength(1);
  });

  it('does not create a record when a recovery manifest cannot be persisted', async () => {
    const root = openManagedRoot(await directory());
    const orphan = 'e'.repeat(32);
    await writeFile(join(root.directory, `${orphan}.bin`), Buffer.from('abc'));
    const quota = new ArtifactQuota({
      installationBytes: 1_000_000,
      operationBytes: 1_000_000,
    });
    const { catalog } = await ArtifactCatalog.load({
      root,
      installationId: 'installation',
      hostId: 'host',
      retentionMs: 10_000,
      readPinMs: 1_000,
      now: () => 5_000,
      maxRecoveryRecords: 100,
      maxActivePins: 64,
      quota,
    });
    // No origin sidecar was written for this data, so it stays unaddressable.
    expect(catalog.all()).toHaveLength(0);
    expect(quota.used()).toBe(3);
  });
});

describe('artifact catalog global pin bound', () => {
  it('refuses a pin beyond the installation-wide bound', async () => {
    const clock = { now: 1_000 };
    const root = openManagedRoot(await directory());
    const quota = new ArtifactQuota({
      installationBytes: 1_000_000,
      operationBytes: 1_000_000,
    });
    for (const suffix of ['1', '2']) {
      const id = suffix.repeat(32);
      const base = manifest();
      const value: ArtifactManifest = {
        ...base,
        artifactId: id,
        data: { file: `${id}.bin`, reservedBytes: 1 },
        byteRange: { start: 0, end: 1 },
        origin: { ...base.origin, streamNumber: Number(suffix) },
      };
      await writeFile(join(root.directory, `${id}.bin`), Buffer.from('x'));
      await writeFile(
        join(root.directory, `${id}.manifest.json`),
        JSON.stringify(value),
      );
    }
    const { catalog } = await ArtifactCatalog.load({
      root,
      installationId: 'installation',
      hostId: 'host',
      retentionMs: 10_000,
      readPinMs: 1_000,
      now: () => clock.now,
      quota,
      maxRecoveryRecords: 100,
      maxActivePins: 2,
    });
    const ids = catalog.all().map((record) => record.manifest.artifactId);
    expect(catalog.acquirePin(ids[0] as string)).not.toBeNull();
    expect(catalog.acquirePin(ids[1] as string)).not.toBeNull();
    expect(catalog.acquirePin(ids[0] as string)).toBeNull();
  });

  it('reports an incomplete recovery when the record budget is exceeded', async () => {
    const root = openManagedRoot(await directory());
    const quota = new ArtifactQuota({
      installationBytes: 1_000_000,
      operationBytes: 1_000_000,
    });
    for (const suffix of ['1', '2', '3']) {
      const id = suffix.repeat(32);
      await writeFile(join(root.directory, `${id}.bin`), Buffer.from('x'));
    }
    const { report } = await ArtifactCatalog.load({
      root,
      installationId: 'installation',
      hostId: 'host',
      retentionMs: 10_000,
      readPinMs: 1_000,
      now: () => 1_000,
      quota,
      maxRecoveryRecords: 2,
      maxActivePins: 64,
    });
    expect(report.complete).toBe(false);
    expect(
      report.warnings.some((warning) => warning.includes('record budget')),
    ).toBe(true);
  });
});

describe('catalog directory setup', () => {
  it('creates the managed artifact directory once', async () => {
    const base = await directory();
    const root = openManagedRoot(base);
    expect(root.directory.endsWith('artifacts')).toBe(true);
    await mkdir(root.directory, { recursive: true });
  });
});
