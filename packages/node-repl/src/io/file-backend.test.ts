// @vitest-environment node
import {
  mkdtemp,
  open as openFile,
  readFile,
  readdir,
  rename,
  rm,
  stat as statPath,
  writeFile,
} from 'node:fs/promises';
import { tmpdir } from 'node:os';
import path from 'node:path';

import { afterEach, describe, expect, it } from 'vitest';

import type { OperationError } from './types.js';
import {
  createNodeFileEndpointBackend,
  type NodeFileEndpointBackend,
  type NodeFileHandle,
} from './file-backend.js';

const dirs: string[] = [];

async function tempDir(): Promise<string> {
  const directory = await mkdtemp(
    path.join(tmpdir(), 'node-repl-file-backend-'),
  );
  dirs.push(directory);
  return directory;
}

afterEach(async () => {
  for (const directory of dirs.splice(0)) {
    await rm(directory, { recursive: true, force: true });
  }
});

const signal = () => new AbortController().signal;
const clock = () => 1_000;
const LATER = 1_000_000;

function backend(
  options: Parameters<typeof createNodeFileEndpointBackend>[0] = {},
): NodeFileEndpointBackend {
  return createNodeFileEndpointBackend({ nowMs: clock, ...options });
}

function expectErrorCode(
  result: { error: { code?: string } | null },
  code: string,
): void {
  expect(result.error?.code).toBe(code);
}

describe('source', () => {
  it('reads exact binary from an offset and reports eof only on a zero read', async () => {
    const directory = await tempDir();
    const payload = Uint8Array.from([0, 1, 2, 255, 0, 7, 0, 9]);
    await writeFile(path.join(directory, 'source.bin'), payload);
    const source = await backend().openSource({
      cwd: directory,
      path: 'source.bin',
      deadlineNativeMs: LATER,
      signal: signal(),
    });
    expect(
      source.identity.kind === 'posix' || source.identity.kind === 'windows',
    ).toBe(true);
    const first = await source.read({
      cursor: 0,
      maxBytes: 4,
      deadlineNativeMs: LATER,
      signal: signal(),
    });
    expect(Array.from(first.bytes)).toEqual([0, 1, 2, 255]);
    expect(first.eof).toBe(false);
    const second = await source.read({
      cursor: 4,
      maxBytes: 8,
      deadlineNativeMs: LATER,
      signal: signal(),
    });
    expect(Array.from(second.bytes)).toEqual([0, 7, 0, 9]);
    expect(second.eof).toBe(false);
    const end = await source.read({
      cursor: 8,
      maxBytes: 8,
      deadlineNativeMs: LATER,
      signal: signal(),
    });
    expect(end.bytes.byteLength).toBe(0);
    expect(end.eof).toBe(true);
    expect(
      await source.close({ deadlineNativeMs: LATER, signal: signal() }),
    ).toEqual({
      complete: true,
      certainty: 'proved',
      pending: [],
    });
    // The handle is genuinely closed: the path can be renamed afterwards.
    await rename(
      path.join(directory, 'source.bin'),
      path.join(directory, 'moved.bin'),
    );
  });

  it('reads eof immediately from an empty file', async () => {
    const directory = await tempDir();
    await writeFile(path.join(directory, 'empty.bin'), '');
    const source = await backend().openSource({
      cwd: directory,
      path: 'empty.bin',
      deadlineNativeMs: LATER,
      signal: signal(),
    });
    const outcome = await source.read({
      cursor: 0,
      maxBytes: 4,
      deadlineNativeMs: LATER,
      signal: signal(),
    });
    expect(outcome.bytes.byteLength).toBe(0);
    expect(outcome.eof).toBe(true);
    await source.close({ deadlineNativeMs: LATER, signal: signal() });
  });

  it('reports a missing source as FILE_NOT_FOUND', async () => {
    const directory = await tempDir();
    await expect(
      backend().openSource({
        cwd: directory,
        path: 'absent.bin',
        deadlineNativeMs: LATER,
        signal: signal(),
      }),
    ).rejects.toMatchObject({ code: 'FILE_NOT_FOUND' });
  });

  it('never truncates a target that is also an open source path', async () => {
    const directory = await tempDir();
    const target = path.join(directory, 'alias.bin');
    await writeFile(target, 'original bytes');
    const source = await backend().openSource({
      cwd: directory,
      path: 'alias.bin',
      deadlineNativeMs: LATER,
      signal: signal(),
    });
    const sink = await backend().openSink({
      cwd: directory,
      path: 'alias.bin',
      overwrite: true,
      deadlineNativeMs: LATER,
      signal: signal(),
    });
    const before = await source.read({
      cursor: 0,
      maxBytes: 32,
      deadlineNativeMs: LATER,
      signal: signal(),
    });
    expect(Buffer.from(before.bytes).toString()).toBe('original bytes');
    await sink.cancel({ deadlineNativeMs: LATER, signal: signal() });
    await sink.close({ deadlineNativeMs: LATER, signal: signal() });
    await source.close({ deadlineNativeMs: LATER, signal: signal() });
  });
});

describe('sink', () => {
  it('reports a missing parent directory as FILE_NOT_FOUND', async () => {
    const directory = await tempDir();
    await expect(
      backend().openSink({
        cwd: directory,
        path: path.join('missing', 'out.bin'),
        overwrite: false,
        deadlineNativeMs: LATER,
        signal: signal(),
      }),
    ).rejects.toMatchObject({ code: 'FILE_NOT_FOUND' });
  });

  it('reports a full destination as DISK_FULL without inventing progress', async () => {
    const directory = await tempDir();
    const sink = await backend({
      openHandle: async () =>
        fakeHandle({
          write: async () => {
            throw Object.assign(new Error('no space left on device'), {
              code: 'ENOSPC',
            });
          },
        }),
    }).openSink({
      endpointId: 'ep.sink',
      path: 'full.bin',
      cwd: directory,
      overwrite: true,
      deadlineNativeMs: LATER,
      signal: signal(),
    });
    const written = await sink.write({
      offset: 0,
      bytes: Uint8Array.from([1, 2, 3]),
      deadlineNativeMs: LATER,
      signal: signal(),
    });
    expect(written).toMatchObject({
      kind: 'rejected',
      acceptedBytes: 0,
      writtenBytes: 0,
      certainty: 'uncertain',
      error: { code: 'DISK_FULL', phase: 'write' },
    });
  });

  it('refuses an existing target without overwrite and creates no partial', async () => {
    const directory = await tempDir();
    await writeFile(path.join(directory, 'target.bin'), 'keep');
    await expect(
      backend().openSink({
        cwd: directory,
        path: 'target.bin',
        overwrite: false,
        deadlineNativeMs: LATER,
        signal: signal(),
      }),
    ).rejects.toMatchObject({ code: 'FILE_EXISTS' });
    expect((await readdir(directory)).sort()).toEqual(['target.bin']);
  });

  it('publishes exact bytes and leaves the target absent until commit', async () => {
    const directory = await tempDir();
    const payload = Uint8Array.from([0, 1, 2, 3, 255, 0]);
    const sink = await backend().openSink({
      cwd: directory,
      path: 'published.bin',
      overwrite: false,
      deadlineNativeMs: LATER,
      signal: signal(),
    });
    expect(sink.partialPath).not.toBeNull();
    await expect(
      statPath(path.join(directory, 'published.bin')),
    ).rejects.toMatchObject({
      code: 'ENOENT',
    });
    const written = await sink.write({
      offset: 0,
      bytes: payload,
      deadlineNativeMs: LATER,
      signal: signal(),
    });
    expect(written.kind).toBe('accepted');
    const commit = await sink.commit({
      deadlineNativeMs: LATER,
      signal: signal(),
    });
    expect(commit).toEqual({
      committed: true,
      bytes: payload.byteLength,
      partialPath: null,
      certainty: 'proved',
      error: null,
    });
    expect(
      Array.from(await readFile(path.join(directory, 'published.bin'))),
    ).toEqual(Array.from(payload));
    expect((await readdir(directory)).sort()).toEqual(['published.bin']);
    expect(
      await sink.close({ deadlineNativeMs: LATER, signal: signal() }),
    ).toEqual({
      complete: true,
      certainty: 'proved',
      pending: [],
    });
  });

  it('with overwrite replaces the target only at commit', async () => {
    const directory = await tempDir();
    const target = path.join(directory, 'replace.bin');
    await writeFile(target, 'old');
    const sink = await backend().openSink({
      cwd: directory,
      path: 'replace.bin',
      overwrite: true,
      deadlineNativeMs: LATER,
      signal: signal(),
    });
    expect(await readFile(target, 'utf8')).toBe('old');
    await sink.write({
      offset: 0,
      bytes: Uint8Array.from([110, 101, 119]),
      deadlineNativeMs: LATER,
      signal: signal(),
    });
    const commit = await sink.commit({
      deadlineNativeMs: LATER,
      signal: signal(),
    });
    expect(commit.committed).toBe(true);
    expect(await readFile(target, 'utf8')).toBe('new');
  });

  it('reports a no-replace race as FILE_EXISTS and retains the losing partial', async () => {
    const directory = await tempDir();
    const first = await backend().openSink({
      cwd: directory,
      path: 'race.bin',
      overwrite: false,
      deadlineNativeMs: LATER,
      signal: signal(),
    });
    const second = await backend().openSink({
      cwd: directory,
      path: 'race.bin',
      overwrite: false,
      deadlineNativeMs: LATER,
      signal: signal(),
    });
    await first.write({
      offset: 0,
      bytes: Uint8Array.from([97]),
      deadlineNativeMs: LATER,
      signal: signal(),
    });
    expect(
      (await first.commit({ deadlineNativeMs: LATER, signal: signal() }))
        .committed,
    ).toBe(true);
    await second.write({
      offset: 0,
      bytes: Uint8Array.from([98]),
      deadlineNativeMs: LATER,
      signal: signal(),
    });
    const losing = await second.commit({
      deadlineNativeMs: LATER,
      signal: signal(),
    });
    expect(losing.committed).toBe(false);
    expectErrorCode(losing, 'FILE_EXISTS');
    expect(losing.partialPath).not.toBeNull();
    expect(Array.from(await readFile(losing.partialPath as string))).toEqual([
      98,
    ]);
    expect(
      Array.from(await readFile(path.join(directory, 'race.bin'))),
    ).toEqual([97]);
    await second.close({ deadlineNativeMs: LATER, signal: signal() });
  });

  it('cancel keeps the partial, the exact bytes and the original target', async () => {
    const directory = await tempDir();
    const target = path.join(directory, 'cancelled.bin');
    await writeFile(target, 'original');
    const sink = await backend().openSink({
      cwd: directory,
      path: 'cancelled.bin',
      overwrite: true,
      deadlineNativeMs: LATER,
      signal: signal(),
    });
    await sink.write({
      offset: 0,
      bytes: Uint8Array.from([120, 121]),
      deadlineNativeMs: LATER,
      signal: signal(),
    });
    const cancelled = await sink.cancel({
      deadlineNativeMs: LATER,
      signal: signal(),
    });
    expect(cancelled.committed).toBe(false);
    expect(cancelled.bytes).toBe(2);
    expect(cancelled.partialPath).not.toBeNull();
    expect(Array.from(await readFile(cancelled.partialPath as string))).toEqual(
      [120, 121],
    );
    expect(await readFile(target, 'utf8')).toBe('original');
    await sink.close({ deadlineNativeMs: LATER, signal: signal() });
  });

  it('commits an empty file', async () => {
    const directory = await tempDir();
    const sink = await backend().openSink({
      cwd: directory,
      path: 'empty-out.bin',
      overwrite: false,
      deadlineNativeMs: LATER,
      signal: signal(),
    });
    const commit = await sink.commit({
      deadlineNativeMs: LATER,
      signal: signal(),
    });
    expect(commit).toMatchObject({
      committed: true,
      bytes: 0,
      partialPath: null,
    });
    expect((await statPath(path.join(directory, 'empty-out.bin'))).size).toBe(
      0,
    );
  });
});

describe('bounded and late completion', () => {
  it('reports a timed-out write as uncertain and emits late proved progress', async () => {
    const directory = await tempDir();
    let real: Awaited<ReturnType<typeof openFile>> | null = null;
    const opened: NodeFileHandle = {
      read: (...args) => {
        if (real === null) throw new Error('not opened');
        return real.read(...args);
      },
      write: async (...args) => {
        await new Promise((resolve) => setTimeout(resolve, 40));
        if (real === null) throw new Error('not opened');
        return real.write(...args);
      },
      stat: (options) => {
        if (real === null) throw new Error('not opened');
        return real.stat(options);
      },
      close: () => {
        if (real === null) return Promise.resolve();
        return real.close();
      },
    };
    const factory = createNodeFileEndpointBackend({
      nowMs: clock,
      openHandle: async (target, flags) => {
        real = await openFile(target, flags);
        return opened;
      },
    });
    const progress: number[] = [];
    const sink = await factory.openSink({
      cwd: directory,
      path: 'late.bin',
      overwrite: false,
      deadlineNativeMs: LATER,
      signal: signal(),
      onWriteProgress: (facts) => {
        progress.push(facts.writtenBytes);
      },
    });
    const outcome = await sink.write({
      offset: 0,
      bytes: Uint8Array.from([1, 2, 3, 4]),
      deadlineNativeMs: 1_005,
      signal: signal(),
    });
    expect(outcome.kind).toBe('rejected');
    if (outcome.kind === 'rejected') {
      expect(outcome.certainty).toBe('uncertain');
      expect(outcome.acceptedBytes).toBe(0);
    }
    await new Promise((resolve) => setTimeout(resolve, 80));
    expect(progress).toEqual([4]);
    const commit = await sink.commit({
      deadlineNativeMs: LATER,
      signal: signal(),
    });
    expect(commit).toMatchObject({
      committed: true,
      bytes: 4,
      partialPath: null,
    });
    expect(
      Array.from(await readFile(path.join(directory, 'late.bin'))),
    ).toEqual([1, 2, 3, 4]);
  });

  it('close waits for an outstanding write and keeps the handle if it cannot', async () => {
    const directory = await tempDir();
    let real: Awaited<ReturnType<typeof openFile>> | null = null;
    // Gate the write so the close observation always precedes settlement,
    // instead of racing a fixed delay against the close timer.
    let releaseWrite: (() => void) | null = null;
    let writeSettled: (() => void) | null = null;
    const writeDone = new Promise<void>((resolve) => {
      writeSettled = resolve;
    });
    const opened: NodeFileHandle = {
      read: (...args) => {
        if (real === null) throw new Error('not opened');
        return real.read(...args);
      },
      write: async (...args) => {
        await new Promise<void>((resolve) => {
          releaseWrite = resolve;
        });
        if (real === null) throw new Error('not opened');
        const result = await real.write(...args);
        writeSettled?.();
        return result;
      },
      stat: (options) => {
        if (real === null) throw new Error('not opened');
        return real.stat(options);
      },
      close: () => {
        if (real === null) return Promise.resolve();
        return real.close();
      },
    };
    const factory = createNodeFileEndpointBackend({
      nowMs: clock,
      openHandle: async (target, flags) => {
        real = await openFile(target, flags);
        return opened;
      },
    });
    const sink = await factory.openSink({
      cwd: directory,
      path: 'closing-write.bin',
      overwrite: false,
      deadlineNativeMs: LATER,
      signal: signal(),
    });
    const write = await sink.write({
      offset: 0,
      bytes: Uint8Array.from([1, 2]),
      deadlineNativeMs: 1_005,
      signal: signal(),
    });
    expect(write.kind).toBe('rejected');
    const early = await sink.close({
      deadlineNativeMs: 1_005,
      signal: signal(),
    });
    expect(early.complete).toBe(false);
    expect(early.pending).toHaveLength(1);
    releaseWrite!();
    await writeDone;
    const late = await sink.close({
      deadlineNativeMs: LATER,
      signal: signal(),
    });
    expect(late).toEqual({ complete: true, certainty: 'proved', pending: [] });
  });

  it('reconciles a failed close on retry instead of caching incomplete', async () => {
    const directory = await tempDir();
    await writeFile(path.join(directory, 'closing.bin'), 'data');
    let failures = 1;
    let real: Awaited<ReturnType<typeof openFile>> | null = null;
    const opened: NodeFileHandle = {
      read: (...args) => {
        if (real === null) throw new Error('not opened');
        return real.read(...args);
      },
      write: (...args) => {
        if (real === null) throw new Error('not opened');
        return real.write(...args);
      },
      stat: (options) => {
        if (real === null) throw new Error('not opened');
        return real.stat(options);
      },
      close: async () => {
        if (failures > 0) {
          failures -= 1;
          throw Object.assign(new Error('injected close failure'), {
            code: 'EPERM',
          });
        }
        if (real !== null) await real.close();
      },
    };
    const factory = createNodeFileEndpointBackend({
      nowMs: clock,
      openHandle: async (target, flags) => {
        real = await openFile(target, flags);
        return opened;
      },
    });
    const source = await factory.openSource({
      cwd: directory,
      path: 'closing.bin',
      deadlineNativeMs: LATER,
      signal: signal(),
    });
    const first = await source.close({
      deadlineNativeMs: LATER,
      signal: signal(),
    });
    expect(first.complete).toBe(false);
    expect(first.pending).toEqual([
      'source:' + path.join(directory, 'closing.bin'),
    ]);
    const retry = await source.close({
      deadlineNativeMs: LATER,
      signal: signal(),
    });
    expect(retry).toEqual({ complete: true, certainty: 'proved', pending: [] });
  });

  it('accepts a proved short write and reports the exact prefix', async () => {
    const directory = await tempDir();
    let real: Awaited<ReturnType<typeof openFile>> | null = null;
    const opened: NodeFileHandle = {
      read: (...args) => {
        if (real === null) throw new Error('not opened');
        return real.read(...args);
      },
      write: async (buffer, offset, length, position) => {
        if (real === null) throw new Error('not opened');
        return real.write(buffer, offset, Math.min(2, length), position);
      },
      stat: (options) => {
        if (real === null) throw new Error('not opened');
        return real.stat(options);
      },
      close: () => {
        if (real === null) return Promise.resolve();
        return real.close();
      },
    };
    const factory = createNodeFileEndpointBackend({
      nowMs: clock,
      openHandle: async (target, flags) => {
        real = await openFile(target, flags);
        return opened;
      },
    });
    const sink = await factory.openSink({
      cwd: directory,
      path: 'short.bin',
      overwrite: false,
      deadlineNativeMs: LATER,
      signal: signal(),
    });
    const outcome = await sink.write({
      offset: 0,
      bytes: Uint8Array.from([1, 2, 3, 4]),
      deadlineNativeMs: LATER,
      signal: signal(),
    });
    expect(outcome).toMatchObject({
      kind: 'accepted',
      acceptedBytes: 2,
      nextOffset: 2,
    });
    await sink.cancel({ deadlineNativeMs: LATER, signal: signal() });
    await sink.close({ deadlineNativeMs: LATER, signal: signal() });
  });
});

describe('pending open retention', () => {
  it('retains a timed-out open until its late handle close is proved', async () => {
    const directory = await tempDir();
    const sourcePath = path.join(directory, 'late-source.bin');
    await writeFile(sourcePath, 'data');
    let resolveOpen!: (handle: NodeFileHandle) => void;
    const factory = createNodeFileEndpointBackend({
      nowMs: clock,
      openHandle: () =>
        new Promise<NodeFileHandle>((resolve) => {
          resolveOpen = resolve;
        }),
    });
    const opening = factory.openSource({
      cwd: directory,
      path: 'late-source.bin',
      endpointId: 'ep-late',
      deadlineNativeMs: 1_005,
      signal: signal(),
    });
    await expect(opening).rejects.toMatchObject({ code: 'DEADLINE_EXPIRED' });
    expect(factory.pendingOpen('ep-late')).toEqual({
      path: sourcePath,
      partialPath: null,
    });
    const early = await factory.cleanupOpen({
      endpointId: 'ep-late',
      deadlineNativeMs: 1_005,
    });
    expect(early).toEqual({
      complete: false,
      certainty: 'uncertain',
      pending: ['open:ep-late'],
    });

    const real = await openFile(sourcePath, 'r');
    let closes = 0;
    let failures = 1;
    const handle: NodeFileHandle = {
      read: (buffer, offset, length, position) =>
        real.read(buffer, offset, length, position),
      write: (buffer, offset, length, position) =>
        real.write(buffer, offset, length, position),
      stat: (options) => real.stat(options),
      close: async () => {
        closes += 1;
        if (failures > 0) {
          failures -= 1;
          throw Object.assign(new Error('injected close failure'), {
            code: 'EPERM',
          });
        }
        await real.close();
      },
    };
    resolveOpen(handle);
    await new Promise((resolve) => setTimeout(resolve, 10));
    const done = await factory.cleanupOpen({
      endpointId: 'ep-late',
      deadlineNativeMs: LATER,
    });
    expect(done).toEqual({ complete: true, certainty: 'proved', pending: [] });
    expect(closes).toBe(2);
    expect(factory.pendingOpen('ep-late')).toBeNull();
  });

  it('retains a timed-out sink open without unlinking its partial', async () => {
    const directory = await tempDir();
    let resolveOpen!: (handle: NodeFileHandle) => void;
    let requested = '';
    const factory = createNodeFileEndpointBackend({
      nowMs: clock,
      randomToken: () => 'pending-token',
      openHandle: (target) => {
        requested = target;
        return new Promise<NodeFileHandle>((resolve) => {
          resolveOpen = resolve;
        });
      },
    });
    const failure = await factory
      .openSink({
        cwd: directory,
        path: 'late-sink.bin',
        endpointId: 'ep-sink',
        overwrite: false,
        deadlineNativeMs: 1_005,
        signal: signal(),
      })
      .then(
        () => null,
        (error: OperationError) => error,
      );
    expect(failure?.code).toBe('DEADLINE_EXPIRED');
    expect(failure?.message).toContain('retained partial');
    expect(factory.pendingOpen('ep-sink')?.partialPath).toBe(requested);

    const real = await openFile(requested, 'wx');
    let closes = 0;
    const handle: NodeFileHandle = {
      read: (buffer, offset, length, position) =>
        real.read(buffer, offset, length, position),
      write: (buffer, offset, length, position) =>
        real.write(buffer, offset, length, position),
      stat: (options) => real.stat(options),
      close: async () => {
        closes += 1;
        await real.close();
      },
    };
    resolveOpen(handle);
    await new Promise((resolve) => setTimeout(resolve, 10));
    expect(closes).toBe(1);
    const afterOpen = await readdir(directory);
    expect(afterOpen.filter((name) => name.endsWith('.partial'))).toHaveLength(
      1,
    );
    const cleanup = await factory.cleanupOpen({
      endpointId: 'ep-sink',
      deadlineNativeMs: LATER,
    });
    expect(cleanup.complete).toBe(true);
    expect(
      (await readdir(directory)).filter((name) => name.endsWith('.partial')),
    ).toHaveLength(1);
    await expect(statPath(requested)).resolves.toBeTruthy();
  });

  it('does not leave an unhandled rejection when an aborted open fails late', async () => {
    const directory = await tempDir();
    await writeFile(path.join(directory, 'aborted.bin'), 'x');
    let rejectOpen!: (error: Error) => void;
    const factory = createNodeFileEndpointBackend({
      nowMs: clock,
      openHandle: () =>
        new Promise<NodeFileHandle>((_resolve, reject) => {
          rejectOpen = reject;
        }),
    });
    const controller = new AbortController();
    const opening = factory.openSource({
      cwd: directory,
      path: 'aborted.bin',
      endpointId: 'ep-aborted',
      deadlineNativeMs: LATER,
      signal: controller.signal,
    });
    controller.abort();
    await expect(opening).rejects.toMatchObject({ code: 'SESSION_RESET' });
    rejectOpen(new Error('late open failure'));
    await new Promise((resolve) => setTimeout(resolve, 10));
    expect(factory.pendingOpen('ep-aborted')).toBeNull();
  });

  it('bounds the pre-open probe and creates no partial', async () => {
    const directory = await tempDir();
    const factory = createNodeFileEndpointBackend({
      nowMs: clock,
      statFile: () => new Promise(() => undefined),
    });
    await expect(
      factory.openSink({
        cwd: directory,
        path: 'probe.bin',
        overwrite: false,
        deadlineNativeMs: 1_005,
        signal: signal(),
      }),
    ).rejects.toMatchObject({ code: 'DEADLINE_EXPIRED' });
    expect(await readdir(directory)).toEqual([]);
  });

  it('retains the handle and fails the open when its identity outlives the deadline', async () => {
    const directory = await tempDir();
    const sourcePath = path.join(directory, 'identity.bin');
    await writeFile(sourcePath, 'x');
    const real = await openFile(sourcePath, 'r');
    const handle: NodeFileHandle = {
      read: (buffer, offset, length, position) =>
        real.read(buffer, offset, length, position),
      write: (buffer, offset, length, position) =>
        real.write(buffer, offset, length, position),
      stat: () => new Promise(() => undefined),
      close: () => real.close(),
    };
    const factory = createNodeFileEndpointBackend({
      nowMs: clock,
      openHandle: async () => handle,
    });
    const failure = await factory
      .openSource({
        cwd: directory,
        path: 'identity.bin',
        endpointId: 'ep-identity',
        deadlineNativeMs: 1_005,
        signal: signal(),
      })
      .then(
        () => null,
        (error: OperationError) => error,
      );
    expect(failure?.code).toBe('DEADLINE_EXPIRED');
    expect(factory.pendingOpen('ep-identity')).toMatchObject({
      path: sourcePath,
    });
    const cleanup = await factory.cleanupOpen({
      endpointId: 'ep-identity',
      deadlineNativeMs: LATER,
    });
    expect(cleanup.complete).toBe(true);
    expect(factory.pendingOpen('ep-identity')).toBeNull();
  });

  it('retries a partial name collision instead of failing the open', async () => {
    const directory = await tempDir();
    let calls = 0;
    const factory = createNodeFileEndpointBackend({
      nowMs: clock,
      randomToken: () => 'token-' + String(calls + 1),
      openHandle: async (target, flags) => {
        calls += 1;
        if (calls === 1) {
          throw Object.assign(new Error('exists'), { code: 'EEXIST' });
        }
        return (await openFile(target, flags)) as unknown as NodeFileHandle;
      },
    });
    const sink = await factory.openSink({
      cwd: directory,
      path: 'retry.bin',
      overwrite: false,
      deadlineNativeMs: LATER,
      signal: signal(),
    });
    expect(calls).toBe(2);
    await sink.cancel({ deadlineNativeMs: LATER, signal: signal() });
    await sink.close({ deadlineNativeMs: LATER, signal: signal() });
  });
});

describe('commit and cancel races', () => {
  it('a cancel that wins during a commit write wait prevents publication', async () => {
    const directory = await tempDir();
    let real: Awaited<ReturnType<typeof openFile>> | null = null;
    const opened: NodeFileHandle = {
      read: (buffer, offset, length, position) => {
        if (real === null) throw new Error('not opened');
        return real.read(buffer, offset, length, position);
      },
      write: async (buffer, offset, length, position) => {
        await new Promise((resolve) => setTimeout(resolve, 40));
        if (real === null) throw new Error('not opened');
        return real.write(buffer, offset, length, position);
      },
      stat: (options) => {
        if (real === null) throw new Error('not opened');
        return real.stat(options);
      },
      close: () => {
        if (real === null) return Promise.resolve();
        return real.close();
      },
    };
    const factory = createNodeFileEndpointBackend({
      nowMs: clock,
      openHandle: async (target, flags) => {
        real = await openFile(target, flags);
        return opened;
      },
    });
    const sink = await factory.openSink({
      cwd: directory,
      path: 'race-commit.bin',
      overwrite: false,
      deadlineNativeMs: LATER,
      signal: signal(),
    });
    const write = sink.write({
      offset: 0,
      bytes: Uint8Array.from([1, 2]),
      deadlineNativeMs: LATER,
      signal: signal(),
    });
    const commit = sink.commit({ deadlineNativeMs: LATER, signal: signal() });
    const cancelled = sink.cancel({
      deadlineNativeMs: LATER,
      signal: signal(),
    });
    const [writeOutcome, commitOutcome, cancelOutcome] = await Promise.all([
      write,
      commit,
      cancelled,
    ]);
    expect(writeOutcome.kind).toBe('accepted');
    expect(commitOutcome.committed).toBe(false);
    expect(cancelOutcome.committed).toBe(false);
    await expect(
      statPath(path.join(directory, 'race-commit.bin')),
    ).rejects.toMatchObject({
      code: 'ENOENT',
    });
    const after = await sink.write({
      offset: 2,
      bytes: Uint8Array.from([3]),
      deadlineNativeMs: LATER,
      signal: signal(),
    });
    expect(after.kind).toBe('rejected');
    if (after.kind === 'rejected') {
      expect(after.error.code).toBe('OPERATION_TERMINAL');
      expect(after.acceptedBytes).toBe(0);
    }
    await sink.close({ deadlineNativeMs: LATER, signal: signal() });
  });

  it('a cancel during a commit close wait prevents publication', async () => {
    const directory = await tempDir();
    let real: Awaited<ReturnType<typeof openFile>> | null = null;
    const opened: NodeFileHandle = {
      read: (buffer, offset, length, position) => {
        if (real === null) throw new Error('not opened');
        return real.read(buffer, offset, length, position);
      },
      write: (buffer, offset, length, position) => {
        if (real === null) throw new Error('not opened');
        return real.write(buffer, offset, length, position);
      },
      stat: (options) => {
        if (real === null) throw new Error('not opened');
        return real.stat(options);
      },
      close: async () => {
        await new Promise((resolve) => setTimeout(resolve, 40));
        if (real !== null) await real.close();
      },
    };
    const factory = createNodeFileEndpointBackend({
      nowMs: clock,
      openHandle: async (target, flags) => {
        real = await openFile(target, flags);
        return opened;
      },
    });
    const sink = await factory.openSink({
      cwd: directory,
      path: 'race-close.bin',
      overwrite: false,
      deadlineNativeMs: LATER,
      signal: signal(),
    });
    await sink.write({
      offset: 0,
      bytes: Uint8Array.from([9]),
      deadlineNativeMs: LATER,
      signal: signal(),
    });
    const commit = sink.commit({ deadlineNativeMs: LATER, signal: signal() });
    const cancelled = sink.cancel({
      deadlineNativeMs: LATER,
      signal: signal(),
    });
    const [commitOutcome, cancelOutcome] = await Promise.all([
      commit,
      cancelled,
    ]);
    expect(commitOutcome.committed).toBe(false);
    expect(cancelOutcome.committed).toBe(false);
    await expect(
      statPath(path.join(directory, 'race-close.bin')),
    ).rejects.toMatchObject({
      code: 'ENOENT',
    });
    await sink.close({ deadlineNativeMs: LATER, signal: signal() });
  });

  it('concurrent commits publish once and agree', async () => {
    const directory = await tempDir();
    const sink = await backend().openSink({
      cwd: directory,
      path: 'once.bin',
      overwrite: false,
      deadlineNativeMs: LATER,
      signal: signal(),
    });
    await sink.write({
      offset: 0,
      bytes: Uint8Array.from([7]),
      deadlineNativeMs: LATER,
      signal: signal(),
    });
    const first = sink.commit({ deadlineNativeMs: LATER, signal: signal() });
    const second = sink.commit({ deadlineNativeMs: LATER, signal: signal() });
    const [left, right] = await Promise.all([first, second]);
    expect(left.committed).toBe(true);
    expect(right.committed).toBe(true);
    expect(left.bytes).toBe(1);
    expect(right.bytes).toBe(1);
    expect(
      Array.from(await readFile(path.join(directory, 'once.bin'))),
    ).toEqual([7]);
    expect((await readdir(directory)).sort()).toEqual(['once.bin']);
  });

  it('rejects writes once a cancel has been accepted', async () => {
    const directory = await tempDir();
    const sink = await backend().openSink({
      cwd: directory,
      path: 'no-write.bin',
      overwrite: false,
      deadlineNativeMs: LATER,
      signal: signal(),
    });
    const cancelled = await sink.cancel({
      deadlineNativeMs: LATER,
      signal: signal(),
    });
    expect(cancelled.committed).toBe(false);
    const outcome = await sink.write({
      offset: 0,
      bytes: Uint8Array.from([1]),
      deadlineNativeMs: LATER,
      signal: signal(),
    });
    expect(outcome.kind).toBe('rejected');
    if (outcome.kind === 'rejected') {
      expect(outcome.error.code).toBe('OPERATION_TERMINAL');
    }
    await expect(
      statPath(path.join(directory, 'no-write.bin')),
    ).rejects.toMatchObject({
      code: 'ENOENT',
    });
    await sink.close({ deadlineNativeMs: LATER, signal: signal() });
  });
});

describe('target identity and settleIo', () => {
  it('reports target identity, null for a missing target, and refuses a hung stat', async () => {
    const directory = await tempDir();
    await writeFile(path.join(directory, 'target.bin'), 'x');
    const factory = backend();
    const existing = await factory.targetIdentity({
      cwd: directory,
      path: 'target.bin',
      deadlineNativeMs: LATER,
      signal: signal(),
    });
    expect(existing?.kind === 'posix' || existing?.kind === 'windows').toBe(
      true,
    );
    expect(
      await factory.targetIdentity({
        cwd: directory,
        path: 'absent.bin',
        deadlineNativeMs: LATER,
        signal: signal(),
      }),
    ).toBeNull();
    const hanging = createNodeFileEndpointBackend({
      nowMs: clock,
      statFile: () => new Promise(() => undefined),
    });
    await expect(
      hanging.targetIdentity({
        cwd: directory,
        path: 'target.bin',
        deadlineNativeMs: 1_005,
        signal: signal(),
      }),
    ).rejects.toMatchObject({ code: 'DEADLINE_EXPIRED' });
    const zero = createNodeFileEndpointBackend({
      nowMs: clock,
      statFile: async () => ({ dev: 0n, ino: 0n }),
    });
    expect(
      await zero.targetIdentity({
        cwd: directory,
        path: 'target.bin',
        deadlineNativeMs: LATER,
        signal: signal(),
      }),
    ).toEqual({ kind: 'unknown' });
  });

  it('settleIo observes an outstanding source read without closing the handle', async () => {
    const directory = await tempDir();
    await writeFile(path.join(directory, 'slow.bin'), 'x');
    let real: Awaited<ReturnType<typeof openFile>> | null = null;
    let releaseRead!: () => void;
    const readGate = new Promise<void>((resolve) => {
      releaseRead = resolve;
    });
    const handle: NodeFileHandle = {
      read: async (buffer, offset, length, position) => {
        await readGate;
        if (real === null) throw new Error('not opened');
        return real.read(buffer, offset, length, position);
      },
      write: (buffer, offset, length, position) => {
        if (real === null) throw new Error('not opened');
        return real.write(buffer, offset, length, position);
      },
      stat: (options) => {
        if (real === null) throw new Error('not opened');
        return real.stat(options);
      },
      close: () => (real === null ? Promise.resolve() : real.close()),
    };
    const factory = createNodeFileEndpointBackend({
      nowMs: clock,
      openHandle: async (target, flags) => {
        real = await openFile(target, flags);
        return handle;
      },
    });
    const source = await factory.openSource({
      cwd: directory,
      path: 'slow.bin',
      deadlineNativeMs: LATER,
      signal: signal(),
    });
    const readFailure = await source
      .read({
        cursor: 0,
        maxBytes: 4,
        deadlineNativeMs: 1_005,
        signal: signal(),
      })
      .then(
        () => null,
        (error: OperationError) => error,
      );
    expect(readFailure?.code).toBe('DEADLINE_EXPIRED');
    expect(await source.settleIo({ deadlineNativeMs: 1_005 })).toEqual({
      complete: false,
      certainty: 'uncertain',
      pending: ['source:' + path.join(directory, 'slow.bin')],
    });
    releaseRead();
    expect(await source.settleIo({ deadlineNativeMs: LATER })).toEqual({
      complete: true,
      certainty: 'proved',
      pending: [],
    });
    expect(
      await source.close({ deadlineNativeMs: LATER, signal: signal() }),
    ).toEqual({
      complete: true,
      certainty: 'proved',
      pending: [],
    });
  });

  it('settleIo observes an outstanding sink write without publishing', async () => {
    const directory = await tempDir();
    let real: Awaited<ReturnType<typeof openFile>> | null = null;
    let releaseWrite!: () => void;
    const writeGate = new Promise<void>((resolve) => {
      releaseWrite = resolve;
    });
    const handle: NodeFileHandle = {
      read: (buffer, offset, length, position) => {
        if (real === null) throw new Error('not opened');
        return real.read(buffer, offset, length, position);
      },
      write: async (buffer, offset, length, position) => {
        await writeGate;
        if (real === null) throw new Error('not opened');
        return real.write(buffer, offset, length, position);
      },
      stat: (options) => {
        if (real === null) throw new Error('not opened');
        return real.stat(options);
      },
      close: () => (real === null ? Promise.resolve() : real.close()),
    };
    const factory = createNodeFileEndpointBackend({
      nowMs: clock,
      openHandle: async (target, flags) => {
        real = await openFile(target, flags);
        return handle;
      },
    });
    const sink = await factory.openSink({
      cwd: directory,
      path: 'slow-sink.bin',
      overwrite: false,
      deadlineNativeMs: LATER,
      signal: signal(),
    });
    const outcome = await sink.write({
      offset: 0,
      bytes: Uint8Array.from([1, 2]),
      deadlineNativeMs: 1_005,
      signal: signal(),
    });
    expect(outcome.kind).toBe('rejected');
    if (outcome.kind === 'rejected') {
      expect(outcome.certainty).toBe('uncertain');
    }
    expect(await sink.settleIo({ deadlineNativeMs: 1_005 })).toEqual({
      complete: false,
      certainty: 'uncertain',
      pending: ['sink:' + (sink.partialPath as string)],
    });
    releaseWrite();
    expect(await sink.settleIo({ deadlineNativeMs: LATER })).toEqual({
      complete: true,
      certainty: 'proved',
      pending: [],
    });
    await expect(
      statPath(path.join(directory, 'slow-sink.bin')),
    ).rejects.toMatchObject({
      code: 'ENOENT',
    });
    await sink.cancel({ deadlineNativeMs: LATER, signal: signal() });
    await sink.close({ deadlineNativeMs: LATER, signal: signal() });
  });
});

function deferred<T>(): {
  readonly promise: Promise<T>;
  resolve(value: T): void;
  reject(error: unknown): void;
} {
  let resolve: (value: T) => void = () => undefined;
  let reject: (error: unknown) => void = () => undefined;
  const promise = new Promise<T>((done, fail) => {
    resolve = done;
    reject = fail;
  });
  return { promise, resolve, reject };
}

function fakeHandle(overrides: Partial<NodeFileHandle> = {}): NodeFileHandle {
  return {
    read: async (_buffer, _offset, length) => ({ bytesRead: length }),
    write: async (_buffer, _offset, length) => ({ bytesWritten: length }),
    stat: async () => ({ dev: 1n, ino: 2n }),
    close: async () => undefined,
    ...overrides,
  };
}

describe('fault and deferred-promise ownership', () => {
  it('never starts a second source read while one is still owned', async () => {
    const directory = await tempDir();
    const gate = deferred<{ bytesRead: number }>();
    let reads = 0;
    const source = await backend({
      openHandle: async () =>
        fakeHandle({
          read: () => {
            reads += 1;
            return gate.promise;
          },
        }),
    }).openSource({
      endpointId: 'ep.source',
      path: 'x.bin',
      cwd: directory,
      deadlineNativeMs: LATER,
      signal: signal(),
    });
    const first = source.read({
      cursor: 0,
      maxBytes: 4,
      deadlineNativeMs: LATER,
      signal: signal(),
    });
    const retried = source.read({
      cursor: 0,
      maxBytes: 4,
      deadlineNativeMs: 1_001,
      signal: signal(),
    });
    await expect(retried).rejects.toMatchObject({ code: 'DEADLINE_EXPIRED' });
    expect(reads).toBe(1);
    gate.resolve({ bytesRead: 4 });
    const outcome = await first;
    expect(outcome.bytes.length).toBe(4);
    const settled = await source.settleIo({ deadlineNativeMs: LATER });
    expect(settled.complete).toBe(true);
  });

  it('reports an owned read as pending and closes only after it settles', async () => {
    const directory = await tempDir();
    const gate = deferred<{ bytesRead: number }>();
    let closes = 0;
    const source = await backend({
      openHandle: async () =>
        fakeHandle({
          read: () => gate.promise,
          close: async () => {
            closes += 1;
          },
        }),
    }).openSource({
      endpointId: 'ep.pending',
      path: 'y.bin',
      cwd: directory,
      deadlineNativeMs: LATER,
      signal: signal(),
    });
    const reading = source.read({
      cursor: 0,
      maxBytes: 4,
      deadlineNativeMs: LATER,
      signal: signal(),
    });
    const pending = await source.settleIo({ deadlineNativeMs: 1_001 });
    expect(pending.complete).toBe(false);
    const earlyClose = await source.close({
      deadlineNativeMs: 1_001,
      signal: signal(),
    });
    expect(earlyClose.complete).toBe(false);
    expect(closes).toBe(0);
    gate.resolve({ bytesRead: 4 });
    await reading;
    const settled = await source.settleIo({ deadlineNativeMs: LATER });
    expect(settled.complete).toBe(true);
    const closed = await source.close({
      deadlineNativeMs: LATER,
      signal: signal(),
    });
    expect(closed.complete).toBe(true);
    expect(closes).toBe(1);
  });

  it('bounds a hung publication and keeps the eventual publish fact', async () => {
    const directory = await tempDir();
    const gate = deferred<void>();
    let renames = 0;
    const sink = await backend({
      openHandle: async () => fakeHandle(),
      renameFile: () => {
        renames += 1;
        return gate.promise;
      },
    }).openSink({
      endpointId: 'ep.sink',
      path: 'out.bin',
      cwd: directory,
      overwrite: true,
      deadlineNativeMs: LATER,
      signal: signal(),
    });
    const written = await sink.write({
      offset: 0,
      bytes: Uint8Array.from([1, 2, 3]),
      deadlineNativeMs: LATER,
      signal: signal(),
    });
    expect(written.kind).toBe('accepted');
    const bounded = await sink.commit({
      deadlineNativeMs: 1_001,
      signal: signal(),
    });
    expect(bounded.committed).toBe(false);
    expect(bounded.certainty).toBe('uncertain');
    expect(renames).toBe(1);
    gate.resolve();
    await new Promise((resolve) => setTimeout(resolve, 0));
    const eventual = await sink.commit({
      deadlineNativeMs: LATER,
      signal: signal(),
    });
    expect(eventual.committed).toBe(true);
    expect(renames).toBe(1);
  });

  it('bounds cancel during a hung publication and never deletes the partial', async () => {
    const directory = await tempDir();
    const gate = deferred<void>();
    const sink = await backend({
      openHandle: async () => fakeHandle(),
      renameFile: () => gate.promise,
    }).openSink({
      endpointId: 'ep.cancel',
      path: 'cancel.bin',
      cwd: directory,
      overwrite: true,
      deadlineNativeMs: LATER,
      signal: signal(),
    });
    await sink.write({
      offset: 0,
      bytes: Uint8Array.from([7]),
      deadlineNativeMs: LATER,
      signal: signal(),
    });
    await sink.commit({ deadlineNativeMs: 1_001, signal: signal() });
    const bounded = await sink.cancel({
      deadlineNativeMs: 1_001,
      signal: signal(),
    });
    expect(bounded.committed).toBe(false);
    expect(bounded.partialPath).toBe(sink.partialPath);
    gate.resolve();
    await new Promise((resolve) => setTimeout(resolve, 0));
    const after = await sink.cancel({
      deadlineNativeMs: LATER,
      signal: signal(),
    });
    expect(after.committed).toBe(true);
  });

  it('keeps close pending while a publication is still unresolved', async () => {
    const directory = await tempDir();
    const gate = deferred<void>();
    let closes = 0;
    const sink = await backend({
      openHandle: async () =>
        fakeHandle({
          close: async () => {
            closes += 1;
          },
        }),
      renameFile: () => gate.promise,
    }).openSink({
      endpointId: 'ep.close',
      path: 'close.bin',
      cwd: directory,
      overwrite: true,
      deadlineNativeMs: LATER,
      signal: signal(),
    });
    await sink.write({
      offset: 0,
      bytes: Uint8Array.from([9]),
      deadlineNativeMs: LATER,
      signal: signal(),
    });
    await sink.commit({ deadlineNativeMs: 1_001, signal: signal() });
    const pending = await sink.close({
      deadlineNativeMs: 1_001,
      signal: signal(),
    });
    expect(pending.complete).toBe(false);
    gate.resolve();
    await new Promise((resolve) => setTimeout(resolve, 0));
    const closed = await sink.close({
      deadlineNativeMs: LATER,
      signal: signal(),
    });
    expect(closed.complete).toBe(true);
    expect(closes).toBe(1);
  });
});
it('bounds a second commit observer by its own earlier deadline', async () => {
  const directory = await tempDir();
  const gate = deferred<void>();
  const sink = await backend({
    openHandle: async () => fakeHandle({ close: () => gate.promise }),
    renameFile: async () => undefined,
  }).openSink({
    endpointId: 'ep.observer',
    path: 'observer.bin',
    cwd: directory,
    overwrite: true,
    deadlineNativeMs: LATER,
    signal: signal(),
  });
  await sink.write({
    offset: 0,
    bytes: Uint8Array.from([1]),
    deadlineNativeMs: LATER,
    signal: signal(),
  });
  const first = sink.commit({ deadlineNativeMs: LATER, signal: signal() });
  await new Promise((resolve) => setTimeout(resolve, 0));
  const second = await sink.commit({
    deadlineNativeMs: 1_001,
    signal: signal(),
  });
  expect(second.committed).toBe(false);
  expect(second.certainty).toBe('uncertain');
  gate.resolve();
  const done = await first;
  expect(done.committed).toBe(true);
});
