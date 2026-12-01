import { mkdtemp, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { describe, expect, it } from 'vitest';
import {
  completeSuccess,
  directories,
  harness,
  managedHandle,
  requestId,
  waitUntil,
} from './operations.broker.harness.js';
describe('managed command-file integration', () => {
  it('explains without admission, dispatches one raw command, and recovers a retained request', async () => {
    const { broker, backend, registry, output } = await harness();
    backend.caps = { ...backend.caps, rawCommandLine: true };
    const cwd = await mkdtemp(join(tmpdir(), 'cmd-broker-'));
    directories.push(cwd);
    await writeFile(join(cwd, 'forward.cmd'), '@echo off\r\n');
    registry.captureCwd = cwd;
    registry.captureEnv = { ComSpec: process.env['ComSpec']!, PATH: cwd };
    const spec = {
      kind: 'cmd-file' as const,
      path: 'forward',
      args: ['', '%PATH%', 'a b'],
      stdin: 'pipe' as const,
    };
    const explained = await broker.explain({ session: managedHandle, spec });
    expect(explained).toMatchObject({
      ok: true,
      value: {
        kind: 'cmd-file',
        argvParser: 'cmd-file',
        argv: [join(cwd, 'forward.cmd'), ...spec.args],
        profile: false,
        interactive: false,
      },
    });
    expect(registry.captures).toBe(0);
    expect(backend.allocations).toBe(0);
    const run = await broker.run({
      session: managedHandle,
      requestId,
      spec,
      waitMs: 50,
    });
    if (!run.ok) throw run.error;
    await waitUntil(() => backend.spawnInput !== null);
    const config = backend.spawnInput!.config;
    expect(config).toMatchObject({ argv: [], stdin: 'pipe', cwd });
    expect(config.commandLine).toContain('/d /e:on /v:off /s /c');
    expect(config.commandLine).toContain('%%cd:~,%PATH%%cd:~,%');
    await completeSuccess(backend, 'result');
    await waitUntil(() => broker.diagnostics().finalized === 1);
    backend.caps = { ...backend.caps, rawCommandLine: false };
    await rm(join(cwd, 'forward.cmd'));
    const replay = await broker.run({
      session: managedHandle,
      requestId,
      spec,
    });
    expect(replay).toMatchObject({
      ok: true,
      value: { operation: { operationId: run.value.operation.operationId } },
    });
    expect(backend.allocations).toBe(1);
    expect((await broker.dispose()).pending).toEqual([]);
    expect(backend.releaseCalls).toBe(1);
    await output.close();
  });

  it('refuses unsupported bundles before claims and malformed or missing targets before native allocation', async () => {
    const { broker, backend, registry, output } = await harness();
    const spec = { kind: 'cmd-file' as const, path: 'missing.cmd' };
    expect(
      await broker.run({ session: managedHandle, requestId, spec }),
    ).toMatchObject({ ok: false, error: { code: 'CAPABILITY_UNAVAILABLE' } });
    expect(registry.captures).toBe(0);
    expect(backend.allocations).toBe(0);
    backend.caps = { ...backend.caps, rawCommandLine: true };
    registry.captureEnv = {
      ComSpec: process.env['ComSpec']!,
      PATH: registry.captureCwd,
    };
    expect(
      await broker.run({
        session: managedHandle,
        requestId,
        spec,
        waitMs: 1000,
      }),
    ).toMatchObject({ ok: false, error: { code: 'PROGRAM_NOT_FOUND' } });
    expect(backend.allocations).toBe(0);
    expect((await broker.dispose()).pending).toEqual([]);
    await output.close();
  });
});

describe('cmd shell raw command line', () => {
  it('explains and launches cmd through the command-file adapter', async () => {
    const { broker, backend, output } = await harness({ shell: true });
    backend.caps = { ...backend.caps, rawCommandLine: true };
    const spec = {
      kind: 'shell' as const,
      engine: 'cmd' as const,
      script: 'echo hi',
      mode: 'script' as const,
    };
    const explained = await broker.explain({ session: managedHandle, spec });
    expect(explained).toMatchObject({
      ok: true,
      value: { kind: 'shell', engine: 'cmd' },
    });

    const run = await broker.run({
      session: managedHandle,
      requestId,
      spec,
      waitMs: 50,
    });
    if (!run.ok) throw run.error;
    await waitUntil(() => backend.spawnInput !== null);
    const config = backend.spawnInput!.config;
    // The raw line carries /d and the owned script path; argv stays empty so
    // the two launch forms are mutually exclusive at the backend.
    expect(config.argv).toEqual([]);
    expect(config.commandLine).toContain('/d /e:on /v:off /s /c');
    expect(config.commandLine).toContain('.cmd');
    expect(config.commandLine).not.toContain('echo hi');
    await completeSuccess(backend, 'ok');
    await waitUntil(() => broker.diagnostics().finalized === 1);
    expect((await broker.dispose()).pending).toEqual([]);
    await output.close();
  });
});
