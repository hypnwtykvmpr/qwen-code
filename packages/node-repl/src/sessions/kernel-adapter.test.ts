import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import type { ChildProcess } from 'node:child_process';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import type { NodeReplExecOutcome } from '../kernel-manager.js';
import { NodeReplSecurityPolicy } from '../security-policy.js';
import { KernelAdapter } from './kernel-adapter.js';

let root: string;
let adapter: KernelAdapter;

function create(envBaseline?: NodeJS.ProcessEnv) {
  return new KernelAdapter({
    cwd: root,
    homeDir: os.homedir(),
    tmpRootDir: path.join(root, 'kernels'),
    readableRoots: [root],
    policy: NodeReplSecurityPolicy.default(),
    ...(envBaseline ? { envBaseline } : {}),
  });
}

function text(outcome: NodeReplExecOutcome): string[] {
  return outcome.events.flatMap((event) =>
    event.type === 'text' ? [event.text] : [],
  );
}

beforeEach(() => {
  root = fs.mkdtempSync(path.join(os.tmpdir(), 'kernel-control-'));
  adapter = create();
});

afterEach(async () => {
  vi.restoreAllMocks();
  await adapter.close();
  if (!adapter.getCleanupState().complete) {
    throw new Error('Owned kernel cleanup remains pending; fixture retained.');
  }
  fs.rmSync(root, { recursive: true, force: true });
});

describe('KernelAdapter development controls', () => {
  it('snapshots an explicit environment without changing the host, including after reset', async () => {
    await adapter.close();
    const key = 'NODE_REPL_ENV_FIXTURE';
    const previous = process.env[key];
    const baseline = { ...process.env, [key]: 'captured' };
    adapter = create(baseline);
    baseline[key] = 'later-mutation';
    const moduleRoot = path.join(root, 'node_modules');
    const moduleDir = path.join(moduleRoot, 'environment-snapshot');
    fs.mkdirSync(moduleDir, { recursive: true });
    fs.writeFileSync(
      path.join(moduleDir, 'package.json'),
      JSON.stringify({
        name: 'environment-snapshot',
        type: 'module',
        exports: './index.js',
      }),
    );
    fs.writeFileSync(
      path.join(moduleDir, 'index.js'),
      `export const value = process.env.${key};`,
    );
    await adapter.manager.addModuleRoot(moduleRoot);
    const code =
      "const environment = await import('environment-snapshot'); nodeRepl.write(environment.value);";
    const initial = await adapter.start({ code, timeoutMs: 10_000 }).completion;
    expect(initial.status).toBe('ok');
    expect(text(initial)).toEqual(['captured']);
    const reset = await adapter.reset();
    expect(reset.cleanup.complete).toBe(true);
    expect(
      text(await adapter.start({ code, timeoutMs: 10_000 }).completion),
    ).toEqual(['captured']);
    expect(process.env[key]).toBe(previous);
  }, 30_000);

  it('cancels a running evaluation before reset and keeps the other kernel usable', async () => {
    const other = create();
    try {
      await adapter.start({ code: 'const oldValue = 1;', timeoutMs: 10_000 })
        .completion;
      await other.start({ code: 'const retained = 2;', timeoutMs: 10_000 })
        .completion;
      const oldGeneration = adapter.getGeneration();
      const ready = path.join(root, 'running');
      const running = adapter.start({
        code: `const fs = await import('node:fs'); fs.writeFileSync(${JSON.stringify(ready)}, 'ready'); await new Promise(resolve => setTimeout(resolve, 60_000));`,
        timeoutMs: 65_000,
      });
      await expect.poll(() => fs.existsSync(ready)).toBe(true);
      const reset = adapter.reset();
      expect(adapter.reset()).toBe(reset);
      expect(() => adapter.start({ code: '', timeoutMs: 100 })).toThrow(
        /resetting/,
      );
      expect(
        text(
          await other.start({
            code: 'nodeRepl.write(retained);',
            timeoutMs: 10_000,
          }).completion,
        ),
      ).toEqual(['2']);
      expect((await running.completion).status).toBe('cancelled');
      expect((await reset).cleanup.complete).toBe(true);
      expect(adapter.getGeneration()).toBeGreaterThan(oldGeneration);
      expect(
        text(
          await adapter.start({
            code: 'nodeRepl.write(typeof oldValue);',
            timeoutMs: 10_000,
          }).completion,
        ),
      ).toEqual(['undefined']);
    } finally {
      await other.close();
      expect(other.getCleanupState().complete).toBe(true);
    }
  }, 30_000);

  it('forwards an already aborted signal without executing the body and closes idempotently', async () => {
    const controller = new AbortController();
    controller.abort();
    const operation = adapter.start({
      code: 'throw new Error("executed");',
      timeoutMs: 10_000,
      signal: controller.signal,
    });
    operation.cancel();
    expect((await operation.completion).status).toBe('cancelled');
    expect(adapter.manager.getKernelPid()).toBeNull();
    const closing = adapter.close();
    expect(adapter.close()).toBe(closing);
    expect(() => adapter.start({ code: '', timeoutMs: 100 })).toThrow(/closed/);
    expect((await closing).cleanup).toEqual({
      complete: true,
      certainty: 'proved',
      pendingProcessIds: [],
    });
  });

  it('exposes the current usage sample and clears it across reset and close', async () => {
    expect(adapter.usage()).toBeNull();
    await adapter.start({ code: 'nodeRepl.write("usage");', timeoutMs: 10_000 })
      .completion;
    const sample = adapter.usage();
    expect(sample).not.toBeNull();
    expect(adapter.manager.currentUsage()).toEqual(sample);
    sample!.rssBytes = -1;
    sample!.cpuMs = -1;
    expect(adapter.manager.currentUsage()).not.toEqual(sample);

    await adapter.reset();
    expect(adapter.usage()).toBeNull();
    await adapter.start({ code: 'nodeRepl.write("usage");', timeoutMs: 10_000 })
      .completion;
    expect(adapter.usage()).not.toBeNull();

    await adapter.close();
    expect(adapter.usage()).toBeNull();
  }, 30_000);

  it('invalidates the visible sample as soon as reset or close is requested', async () => {
    await adapter.start({ code: 'nodeRepl.write("usage");', timeoutMs: 10_000 })
      .completion;
    expect(adapter.usage()).not.toBeNull();
    const resetting = adapter.reset();
    expect(adapter.usage()).toBeNull();
    await resetting;
    expect(adapter.usage()).toBeNull();

    await adapter.start({ code: 'nodeRepl.write("usage");', timeoutMs: 10_000 })
      .completion;
    expect(adapter.usage()).not.toBeNull();
    const closing = adapter.close();
    expect(adapter.usage()).toBeNull();
    await closing;
    expect(adapter.usage()).toBeNull();
  }, 30_000);

  it('retains failed temporary cleanup for explicit reconciliation', async () => {
    await adapter.start({ code: 'nodeRepl.write("ready");', timeoutMs: 10_000 })
      .completion;
    const tempDir = adapter.manager.getSessionTmpDir()!;
    const remove = vi.spyOn(fs, 'rmSync').mockImplementation(() => {
      throw new Error('fixture cleanup unavailable');
    });
    try {
      expect((await adapter.close()).cleanup.complete).toBe(false);
      expect(adapter.manager.getSessionTmpDir()).toBe(tempDir);
      expect(fs.existsSync(tempDir)).toBe(true);
    } finally {
      remove.mockRestore();
    }
    expect(adapter.reconcileCleanup().complete).toBe(true);
    expect(fs.existsSync(tempDir)).toBe(false);
  }, 30_000);

  it('keeps retirement reserved until an in-flight stop helper settles after child exit', async () => {
    await adapter.start({ code: 'nodeRepl.write("ready");', timeoutMs: 10_000 })
      .completion;
    const internals = adapter.manager as unknown as {
      kernel: {
        child: ChildProcess;
        pid: number;
        toKernel: NodeJS.WritableStream;
      };
      waitForExit(child: ChildProcess, timeoutMs: number): Promise<boolean>;
      signalProcessTree(handle: unknown, hard: boolean): Promise<void>;
    };
    const handle = internals.kernel;
    const tempDir = adapter.manager.getSessionTmpDir()!;
    let releaseHelper!: () => void;
    const helper = new Promise<void>((resolve) => {
      releaseHelper = resolve;
    });
    const write = vi.spyOn(handle.toKernel, 'write').mockReturnValue(true);
    const wait = vi
      .spyOn(internals, 'waitForExit')
      .mockImplementation(
        async (child) => child.exitCode !== null || child.signalCode !== null,
      );
    const signal = vi
      .spyOn(internals, 'signalProcessTree')
      .mockReturnValue(helper);
    try {
      const closing = adapter.close();
      await expect.poll(() => signal.mock.calls.length).toBe(1);
      handle.child.kill('SIGKILL');
      await expect
        .poll(
          () =>
            handle.child.exitCode !== null || handle.child.signalCode !== null,
        )
        .toBe(true);
      expect(adapter.getCleanupState().complete).toBe(false);
      expect(fs.existsSync(tempDir)).toBe(true);
      releaseHelper();
      expect((await closing).cleanup.complete).toBe(true);
      expect(fs.existsSync(tempDir)).toBe(false);
    } finally {
      releaseHelper();
      write.mockRestore();
      wait.mockRestore();
      signal.mockRestore();
      if (handle.child.exitCode === null && handle.child.signalCode === null)
        handle.child.kill('SIGKILL');
      await expect.poll(() => adapter.getCleanupState().complete).toBe(true);
    }
  }, 30_000);

  it('retains an unconfirmed owned kernel and its temp directory until actual exit', async () => {
    await adapter.start({ code: 'nodeRepl.write("ready");', timeoutMs: 10_000 })
      .completion;
    const internals = adapter.manager as unknown as {
      kernel: {
        child: ChildProcess;
        pid: number;
        toKernel: NodeJS.WritableStream;
      };
      waitForExit(child: ChildProcess, timeoutMs: number): Promise<boolean>;
      signalProcessTree(handle: unknown, hard: boolean): Promise<void>;
    };
    const handle = internals.kernel;
    const tempDir = adapter.manager.getSessionTmpDir()!;
    const write = vi.spyOn(handle.toKernel, 'write').mockReturnValue(true);
    const wait = vi.spyOn(internals, 'waitForExit').mockResolvedValue(false);
    const signal = vi.spyOn(internals, 'signalProcessTree').mockResolvedValue();
    try {
      const reset = await adapter.reset();
      expect(reset.cleanup).toEqual({
        complete: false,
        certainty: 'uncertain',
        pendingProcessIds: [handle.pid],
      });
      const refused = await adapter.start({
        code: 'nodeRepl.write("must not run");',
        timeoutMs: 10_000,
      }).completion;
      expect(refused.status).toBe('crashed');
      expect(refused.error?.message).toMatch(/cleanup is still pending/);
      expect(adapter.manager.getKernelPid()).toBeNull();
      expect((await adapter.close()).cleanup.complete).toBe(false);
      expect(fs.existsSync(tempDir)).toBe(true);
    } finally {
      write.mockRestore();
      wait.mockRestore();
      signal.mockRestore();
      // This exact owned child remains alive; no remembered PID is reused.
      if (handle.child.exitCode === null && handle.child.signalCode === null)
        handle.child.kill('SIGKILL');
      await expect.poll(() => adapter.getCleanupState().complete).toBe(true);
    }
    expect(fs.existsSync(tempDir)).toBe(false);
  }, 30_000);
});
