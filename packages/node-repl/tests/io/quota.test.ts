/**
 * @license
 * Copyright 2026 Qwen Team
 * SPDX-License-Identifier: Apache-2.0
 */

/**
 * ACCEPTANCE ART-04.1: quota reservation is atomic across concurrent writers.
 *
 * These cases drive the real broker with a shrunken artifact quota so the
 * refusal is produced at admission by the same ledger the 2 GiB / 10 GiB
 * defaults use. The disk-full path is driven through the development-only
 * output-store write fault, which the executable never passes and no MCP input
 * reaches; it applies an ENOSPC to one capture data write.
 */

import { readFileSync, readdirSync, realpathSync, statSync } from 'node:fs';
import path from 'node:path';
import { afterEach, describe, expect, it } from 'vitest';

import { createDefaultLimits } from '../../src/io/limits.js';
import type { OutputStoreProbes } from '../../src/io/output/store.js';
import type { LimitSet, OperationStatus } from '../../src/io/types.js';
import {
  inventory,
  startCapBroker,
  type CapBroker,
} from './fixtures/cap/harness.js';

const brokers: CapBroker[] = [];

async function broker(
  limits: LimitSet,
  probes?: OutputStoreProbes,
): Promise<CapBroker> {
  const started = await startCapBroker({
    limits,
    ...(probes === undefined ? {} : { probes }),
  });
  brokers.push(started);
  return started;
}

afterEach(async () => {
  for (const started of brokers.splice(0)) await started.close();
});

function limitsWith(
  operationBytes: number,
  installationBytes: number,
): LimitSet {
  const limits = createDefaultLimits();
  limits.artifacts.perOperationBytes = operationBytes;
  limits.artifacts.perInstallationBytes = installationBytes;
  return limits;
}

async function settle(
  b: CapBroker,
  session: string,
  operation: string,
): Promise<OperationStatus> {
  // Wall-clock, not an attempt budget: a version-driven io_wait reply returns
  // at once, so a fixed count can burn out before cleanup is even due. The last
  // observation is still returned, because a disk-full operation may end with
  // cleanup that never proves complete.
  const deadline = Date.now() + 10_000;
  let version: number | undefined;
  let status: OperationStatus | undefined;
  while (Date.now() < deadline) {
    status = (
      await b.ok<{ status: OperationStatus }>('io_wait', {
        session,
        operation,
        maxWaitMs: 2_000,
        ...(version === undefined ? {} : { afterVersion: version }),
      })
    ).status;
    version = status.version;
    if (status.terminal !== null && status.cleanupComplete) break;
    await new Promise((resolve) => setTimeout(resolve, 100));
  }
  if (status === undefined)
    throw new Error('operation ' + operation + ' never settled');
  return status;
}

const shell = (script: string) => ({
  kind: 'shell',
  engine: 'pwsh',
  script,
  mode: 'script',
});

describe('ART-04.1 quota reservation and disk-full behavior', () => {
  it('refuses a capture larger than the per-operation quota before admission', async () => {
    const b = await broker(limitsWith(8, 10_000));
    const session = await b.session();
    const requestId = b.requestId();
    const refused = await b.call<unknown>('io_run', {
      session,
      requestId,
      spec: shell("'x' * 32"),
      waitMs: 500,
    });
    expect(refused.ok).toBe(false);
    if (refused.ok) return;
    expect(refused.error).toMatchObject({
      code: 'ARTIFACT_QUOTA_EXCEEDED',
      phase: 'artifact',
      retryable: false,
      dimension: 'artifacts.perOperationBytes',
      scope: requestId,
    });
    expect(String(refused.error.message)).toContain('operation capture limit');

    // A refused admission leaves no operation behind.
    const listed = await inventory(b);
    expect(listed.operations).toEqual([]);
  }, 60_000);

  it('reserves one installation quota atomically and releases it at settlement', async () => {
    // One admitted capture reserves 4117 bytes of the 5000-byte installation
    // quota, so a concurrent writer cannot also reserve it.
    const b = await broker(limitsWith(1_000_000, 5_000));
    const session = await b.session();
    const first = await b.call<{ operation: { operationId: string } }>(
      'io_run',
      {
        session,
        requestId: b.requestId(),
        spec: shell('Start-Sleep -Milliseconds 1500; Write-Output done'),
        waitMs: 300,
      },
    );
    expect(first.ok).toBe(true);
    if (!first.ok) return;
    const operation = first.result.operation.operationId;

    const concurrent = await b.call<unknown>('io_run', {
      session,
      requestId: b.requestId(),
      spec: shell("Write-Output 'concurrent'"),
      waitMs: 300,
    });
    expect(concurrent.ok).toBe(false);
    if (concurrent.ok) return;
    expect(concurrent.error).toMatchObject({
      code: 'ARTIFACT_QUOTA_EXCEEDED',
      dimension: 'artifacts.perInstallationBytes',
      scope: 'installation',
      retryable: false,
    });

    // Wall-clock, not an attempt budget: a version-driven io_wait reply returns
    // at once, so a fixed count can burn out before cleanup is even due.
    const deadline = Date.now() + 50_000;
    let version: number | undefined;
    let status:
      | { terminal: unknown; cleanupComplete: boolean; version: number }
      | undefined;
    while (Date.now() < deadline) {
      status = (
        await b.ok<{
          status: {
            terminal: unknown;
            cleanupComplete: boolean;
            version: number;
          };
        }>('io_wait', {
          session,
          operation,
          maxWaitMs: 2_000,
          ...(version === undefined ? {} : { afterVersion: version }),
        })
      ).status;
      version = status.version;
      if (status.terminal !== null && status.cleanupComplete) break;
      await new Promise((resolve) => setTimeout(resolve, 100));
    }
    expect(status?.cleanupComplete, JSON.stringify(status)).toBe(true);

    // The reservation returns once the owner is settled.
    const admitted = await b.call<unknown>('io_run', {
      session,
      requestId: b.requestId(),
      spec: shell("Write-Output 'after-release'"),
      waitMs: 500,
    });
    expect(admitted.ok).toBe(true);
  }, 60_000);

  it('leaves the .partial file and no receipt when the first capture write is full', async () => {
    let writes = 0;
    const b = await broker(limitsWith(1_000_000, 1_000_000), {
      writeFault: () => {
        writes += 1;
        if (writes > 1) return null;
        const error = new Error(
          'ENOSPC: no space left on device',
        ) as NodeJS.ErrnoException;
        error.code = 'ENOSPC';
        return error;
      },
    });
    const session = await b.session();
    const run = await b.call<{ operation: { operationId: string } }>('io_run', {
      session,
      requestId: b.requestId(),
      spec: {
        ...shell("'x' * 4096"),
        output: { capture: 'artifact' },
      },
      waitMs: 500,
    });
    expect(run.ok).toBe(true);
    if (!run.ok) return;
    const status = await settle(b, session, run.result.operation.operationId);
    expect(status.terminal).not.toBe('succeeded');

    const full = status.secondaryErrors.find(
      (error) => error.code === 'DISK_FULL',
    );
    expect(full).toBeDefined();
    expect(full).toMatchObject({
      phase: 'running',
      retryable: false,
      partialOutput: { retainedBytes: 0 },
    });
    const partialPath = String(full?.scope);
    expect(partialPath.endsWith('.partial')).toBe(true);
    expect(path.dirname(partialPath)).toBe(
      // The managed store reports the resolved artifact directory, which is the
      // same directory under the state root even where that root is a symlink.
      realpathSync(path.join(b.stateDirectory, 'artifacts')),
    );

    // The partial data and its origin metadata are left behind; nothing was
    // renamed and no manifest or receipt claims the capture.
    const directory = path.join(b.stateDirectory, 'artifacts');
    const names = readdirSync(directory);
    expect(names.some((name) => name.endsWith('.partial'))).toBe(true);
    expect(names.some((name) => name.endsWith('.origin.json'))).toBe(true);
    expect(names.some((name) => name.endsWith('.manifest.json'))).toBe(false);
    expect(names.some((name) => name.endsWith('.bin'))).toBe(false);
    expect(statSync(partialPath).size).toBe(0);
    expect(status.artifacts).toEqual([]);

    const diagnostics = await b.ok<{
      recentErrors: Array<{
        code: string;
        partialOutput?: { retainedBytes: number };
      }>;
    }>('io_diagnose', { session });
    expect(
      diagnostics.recentErrors.find((error) => error.code === 'DISK_FULL'),
    ).toMatchObject({ partialOutput: { retainedBytes: 0 } });
  }, 60_000);

  it('reports the exact retained byte count and never a success record', async () => {
    let writes = 0;
    const b = await broker(limitsWith(1_000_000, 1_000_000), {
      writeFault: () => {
        writes += 1;
        if (writes < 2) return null;
        const error = new Error(
          'ENOSPC: no space left on device',
        ) as NodeJS.ErrnoException;
        error.code = 'ENOSPC';
        return error;
      },
    });
    const session = await b.session();
    const run = await b.call<{ operation: { operationId: string } }>('io_run', {
      session,
      requestId: b.requestId(),
      spec: {
        ...shell("'x' * 400000"),
        output: { capture: 'artifact' },
      },
      waitMs: 500,
    });
    expect(run.ok).toBe(true);
    if (!run.ok) return;
    const status = await settle(b, session, run.result.operation.operationId);
    expect(status.terminal).not.toBe('succeeded');

    const full = status.secondaryErrors.find(
      (error) => error.code === 'DISK_FULL',
    );
    expect(full).toBeDefined();
    const retained = full?.partialOutput?.retainedBytes ?? -1;
    expect(retained).toBeGreaterThan(0);

    const receipt = status.artifacts[0];
    expect(receipt).toBeDefined();
    expect(receipt?.state).toBe('uncertain');
    expect(receipt?.digest).toBeNull();
    expect(receipt?.byteRange.end).toBe(retained);
    expect(statSync(receipt!.localPath).size).toBe(retained);

    const directory = path.join(b.stateDirectory, 'artifacts');
    const names = readdirSync(directory);
    expect(names.some((name) => name.endsWith('.partial'))).toBe(false);
    const manifests = names.filter((name) => name.endsWith('.manifest.json'));
    expect(manifests).toHaveLength(1);
    const manifest = JSON.parse(
      readFileSync(path.join(directory, manifests[0] as string), 'utf8'),
    ) as { state: string; byteRange: { end: number } };
    expect(manifest.state).toBe('uncertain');
    expect(manifest.byteRange.end).toBe(retained);

    const diagnostics = await b.ok<{
      recentErrors: Array<{
        code: string;
        partialOutput?: { retainedBytes: number };
      }>;
    }>('io_diagnose', { session });
    expect(
      diagnostics.recentErrors.find((error) => error.code === 'DISK_FULL'),
    ).toMatchObject({ partialOutput: { retainedBytes: retained } });
  }, 60_000);
});
