/** SPDX-License-Identifier: Apache-2.0 */
import { mkdirSync, mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import path from 'node:path';
import { expect, it, vi } from 'vitest';

const mocks = vi.hoisted(() => ({
  create: vi.fn(),
  probe: vi.fn(),
  existingProbe: vi.fn(),
  drain: vi.fn(),
  catalog: vi.fn(),
  hostId: vi.fn(),
}));
vi.mock('./experimental-server.js', () => ({
  createExperimentalNodeReplMcpServer: mocks.create,
  ExperimentalStartupFailure: class extends AggregateError {
    constructor(
      startup: unknown,
      cleanup: unknown,
      readonly retryCleanup: () => Promise<void>,
    ) {
      super([startup, cleanup], 'Startup failed with retained cleanup.');
    }
  },
}));
vi.mock('./mcp-server.js', () => ({
  resolveContextFromEnv: () => ({}),
}));
vi.mock('./io/file-identity-probe.js', () => ({
  assertConsistentFileIdentity: mocks.probe,
  assertExistingFileIdentity: mocks.existingProbe,
}));
vi.mock('./io/drain-cli.js', () => ({ runDrainCli: mocks.drain }));
vi.mock('./io/catalog-cli.js', () => ({
  readLocalHostId: mocks.hostId,
  runCatalogCli: mocks.catalog,
}));
import {
  probeExperimentalStateFilesystem,
  runExperimentalCli,
  runExperimentalServer,
} from './experimental.js';
import { ExperimentalStartupFailure } from './experimental-server.js';

// Node's rawListeners declaration returns Function[]; removal only requires
// the exact callable identity, without invoking or wrapping that listener.
function isListener(value: unknown): value is (...args: unknown[]) => void {
  return typeof value === 'function';
}

function effects() {
  vi.useFakeTimers({ toFake: ['setTimeout', 'clearTimeout'] });
  const scratch = mkdtempSync(path.join(tmpdir(), 'experimental-entry-'));
  const stateDirectory = path.join(scratch, 'state');
  vi.stubEnv('NODE_REPL_IO_STATE_DIR', stateDirectory);
  mocks.probe.mockReset().mockResolvedValue(undefined);
  mocks.existingProbe.mockReset().mockResolvedValue(undefined);
  mocks.drain.mockReset().mockResolvedValue(0);
  mocks.catalog.mockReset().mockResolvedValue(0);
  mocks.hostId.mockReset().mockResolvedValue('host');
  const signals = ['SIGINT', 'SIGTERM', 'SIGHUP'] as const;
  const processListeners = new Map(
    signals.map((signal) => [signal, new Set(process.rawListeners(signal))]),
  );
  const stdinListeners = new Map(
    ['end', 'close'].map((event) => [
      event,
      new Set(process.stdin.rawListeners(event)),
    ]),
  );
  const previousExitCode = process.exitCode;
  const writes: string[] = [];
  const stderr = vi
    .spyOn(process.stderr, 'write')
    .mockImplementation((text) => {
      writes.push(String(text));
      return true;
    });
  const pause = vi.spyOn(process.stdin, 'pause').mockReturnValue(process.stdin);
  const expectReleased = () => {
    for (const signal of signals)
      expect(new Set(process.rawListeners(signal))).toEqual(
        processListeners.get(signal),
      );
    for (const event of ['end', 'close'])
      expect(new Set(process.stdin.rawListeners(event))).toEqual(
        stdinListeners.get(event),
      );
    expect(vi.getTimerCount()).toBe(0);
  };
  return {
    writes,
    pause,
    stateDirectory,
    expectReleased,
    restore: () => {
      vi.clearAllTimers();
      vi.useRealTimers();
      for (const signal of signals)
        for (const listener of process.rawListeners(signal))
          if (
            !processListeners.get(signal)!.has(listener) &&
            isListener(listener)
          )
            process.removeListener(signal, listener);
      for (const event of ['end', 'close'])
        for (const listener of process.stdin.rawListeners(event))
          if (!stdinListeners.get(event)!.has(listener) && isListener(listener))
            process.stdin.removeListener(event, listener);
      pause.mockRestore();
      stderr.mockRestore();
      process.exitCode = previousExitCode;
      mocks.create.mockReset();
      mocks.probe.mockReset();
      mocks.existingProbe.mockReset();
      mocks.drain.mockReset();
      mocks.catalog.mockReset();
      mocks.hostId.mockReset();
      vi.unstubAllEnvs();
      rmSync(scratch, { recursive: true, force: true });
    },
  };
}
function runtime(dispose: () => Promise<void>) {
  return {
    dispose,
    server: {
      server: { onclose: undefined as (() => void) | undefined },
      connect: vi.fn(async () => undefined),
      close: vi.fn(async () => undefined),
    },
  };
}

it('retries the same retained runtime after failed event-driven cleanup', async () => {
  const e = effects();
  const dispose = vi
    .fn<() => Promise<void>>()
    .mockRejectedValueOnce(new Error('owned cleanup pending'))
    .mockResolvedValue(undefined);
  const owned = runtime(dispose);
  const { server } = owned;
  mocks.create.mockResolvedValue(owned);
  try {
    await runExperimentalServer();
    expect(server.connect).toHaveBeenCalledTimes(1);
    const onclose = server.server.onclose;
    expect(onclose).toBeTypeOf('function');
    // Invoke the actual installed server-close event handler. No OS signal,
    // stdin close, process kill, native worker or second broker is involved.
    onclose!();
    await vi.advanceTimersByTimeAsync(0);
    expect(e.writes.join('')).toContain('owned cleanup pending');
    expect(dispose).toHaveBeenCalledTimes(1);
    onclose!();
    await vi.advanceTimersByTimeAsync(0);
    expect(dispose).toHaveBeenCalledTimes(2);
    expect(mocks.create).toHaveBeenCalledTimes(1);
    expect(server.connect).toHaveBeenCalledTimes(1);
    expect(server.close).toHaveBeenCalled();
    e.expectReleased();
  } finally {
    e.restore();
  }
});

it('a lone close event keeps one cleanup retry timer until the same runtime is reaped', async () => {
  const e = effects();
  const dispose = vi
    .fn<() => Promise<void>>()
    .mockRejectedValueOnce(new Error('first pending observation'))
    .mockRejectedValueOnce(new Error('still pending'))
    .mockResolvedValue(undefined);
  const owned = runtime(dispose);
  mocks.create.mockResolvedValue(owned);
  try {
    await runExperimentalServer();
    owned.server.server.onclose!();
    await vi.advanceTimersByTimeAsync(0);
    expect(dispose).toHaveBeenCalledTimes(1);
    expect(vi.getTimerCount()).toBe(1);
    expect(e.pause).not.toHaveBeenCalled();
    await vi.advanceTimersByTimeAsync(999);
    expect(dispose).toHaveBeenCalledTimes(1);
    await vi.advanceTimersByTimeAsync(1);
    expect(dispose).toHaveBeenCalledTimes(2);
    expect(vi.getTimerCount()).toBe(1);
    expect(e.pause).not.toHaveBeenCalled();
    expect(e.writes).toHaveLength(1);
    await vi.advanceTimersByTimeAsync(1000);
    expect(dispose).toHaveBeenCalledTimes(3);
    expect(mocks.create).toHaveBeenCalledTimes(1);
    expect(owned.server.connect).toHaveBeenCalledTimes(1);
    expect(e.pause).toHaveBeenCalledTimes(1);
    e.expectReleased();
    await vi.advanceTimersByTimeAsync(10_000);
    expect(dispose).toHaveBeenCalledTimes(3);
  } finally {
    e.restore();
  }
});

it('retries the failed-start exact cleanup continuation without remaking a runtime or replacing the startup error', async () => {
  const e = effects();
  const retryCleanup = vi
    .fn<() => Promise<void>>()
    .mockRejectedValueOnce(new Error('startup cleanup still pending'))
    .mockResolvedValue(undefined);
  const startup = new ExperimentalStartupFailure(
    new Error('original startup failure'),
    new Error('original pending cleanup'),
    retryCleanup,
  );
  mocks.create.mockRejectedValue(startup);
  try {
    await expect(runExperimentalServer()).rejects.toBe(startup);
    expect(retryCleanup).toHaveBeenCalledTimes(1);
    expect(vi.getTimerCount()).toBe(1);
    expect(e.pause).not.toHaveBeenCalled();
    await vi.advanceTimersByTimeAsync(1000);
    expect(retryCleanup).toHaveBeenCalledTimes(2);
    expect(mocks.create).toHaveBeenCalledTimes(1);
    expect(e.writes).toHaveLength(1);
    expect(e.pause).toHaveBeenCalledTimes(1);
    e.expectReleased();
    await vi.advanceTimersByTimeAsync(10_000);
    expect(retryCleanup).toHaveBeenCalledTimes(2);
  } finally {
    e.restore();
  }
});

it('probes the state-root filesystem before creating the server runtime', async () => {
  const e = effects();
  const failure = new Error('identity probe failed');
  mocks.probe.mockRejectedValueOnce(failure);
  try {
    await expect(runExperimentalServer()).rejects.toBe(failure);
    expect(mocks.probe).toHaveBeenCalledTimes(1);
    expect(mocks.probe).toHaveBeenCalledWith({
      directory: e.stateDirectory,
    });
    expect(mocks.create).not.toHaveBeenCalled();
  } finally {
    e.restore();
  }
});

it('runs exactly one state-root probe on normal server startup', async () => {
  const e = effects();
  const owned = runtime(vi.fn(async () => undefined));
  mocks.create.mockResolvedValue(owned);
  try {
    await runExperimentalServer();
    expect(mocks.probe).toHaveBeenCalledTimes(1);
    expect(mocks.probe).toHaveBeenCalledWith({
      directory: e.stateDirectory,
    });
    expect(mocks.create).toHaveBeenCalledTimes(1);
    owned.server.server.onclose!();
    await vi.advanceTimersByTimeAsync(0);
    e.expectReleased();
  } finally {
    e.restore();
  }
});

it('read-only probing compares an existing state file without a writable state probe', async () => {
  const e = effects();
  try {
    mkdirSync(e.stateDirectory, { recursive: true });
    writeFileSync(path.join(e.stateDirectory, 'a-unrelated'), 'x');
    const record = path.join(e.stateDirectory, 'installation-id');
    writeFileSync(record, '{}');
    await probeExperimentalStateFilesystem(e.stateDirectory, false);
    expect(mocks.existingProbe).toHaveBeenCalledWith({ file: record });
    expect(mocks.probe).not.toHaveBeenCalled();
  } finally {
    e.restore();
  }
});

it('read-only probing uses scratch only when the state directory is absent or empty', async () => {
  const e = effects();
  try {
    await probeExperimentalStateFilesystem(e.stateDirectory, false);
    expect(mocks.probe).toHaveBeenCalledWith({ directory: tmpdir() });
    mocks.probe.mockClear();
    mkdirSync(e.stateDirectory, { recursive: true });
    await probeExperimentalStateFilesystem(e.stateDirectory, false);
    expect(mocks.probe).toHaveBeenCalledWith({ directory: tmpdir() });
    expect(mocks.existingProbe).not.toHaveBeenCalled();
  } finally {
    e.restore();
  }
});

it.each(['drain', 'artifact'] as const)(
  'routes %s through the read-only state probe before its local command',
  async (mode) => {
    const e = effects();
    try {
      mkdirSync(e.stateDirectory, { recursive: true });
      writeFileSync(path.join(e.stateDirectory, 'a-unrelated'), 'x');
      const record = path.join(e.stateDirectory, 'installation-id');
      writeFileSync(record, '{}');
      await runExperimentalCli([mode, '--help']);
      expect(mocks.existingProbe).toHaveBeenCalledWith({ file: record });
      expect(mocks.probe).not.toHaveBeenCalled();
      if (mode === 'drain') {
        expect(mocks.drain).toHaveBeenCalledWith(
          ['--help'],
          expect.objectContaining({ stateDirectory: e.stateDirectory }),
        );
        expect(mocks.catalog).not.toHaveBeenCalled();
      } else {
        expect(mocks.hostId).toHaveBeenCalledWith(e.stateDirectory);
        expect(mocks.catalog).toHaveBeenCalledWith(
          ['--help'],
          expect.objectContaining({
            stateDirectory: e.stateDirectory,
            localHostId: 'host',
          }),
        );
        expect(mocks.drain).not.toHaveBeenCalled();
      }
    } finally {
      e.restore();
    }
  },
);
