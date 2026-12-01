import { createHash } from 'node:crypto';
import { createSocket, type Socket } from 'node:dgram';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { describe, expect, it, vi } from 'vitest';
import { JournalStore } from './journal.js';
import type { AdmissionRecord } from './admission-types.js';

it('does not repeatedly rewrite a large retained snapshot after one small append', async () => {
  const directory = fs.mkdtempSync(path.join(os.tmpdir(), 'journal-cadence-'));
  const store = await JournalStore.open({ directory, compactAtBytes: 1000 });
  const record = (requestId: string): AdmissionRecord => ({
    requestId,
    kind: 'session',
    canonicalHash: 'fixture',
    owner: null,
    workerIncarnation: null,
    configVersion: 1,
    lookup: {
      lookupKind: 'session',
      session: { state: 'closed' },
    } as AdmissionRecord['lookup'],
    reservations: {},
    version: 3,
    phase: 'terminal',
    requestIdTimestamp: 1,
    admittedAt: 1,
    lifecycleResolvedAt: 2,
    reservationsReleased: true,
  });
  try {
    const records = Array.from({ length: 8 }, (_, index) =>
      record(String(index)),
    );
    for (const item of records) await store.appendPut(item, 2);
    expect(store.shouldCompact()).toBe(true);
    await store.compact(records, 2);
    expect(store.fileBytes).toBeGreaterThan(1000);
    expect(store.shouldCompact()).toBe(false);
    await store.appendPut(record('next'), 3);
    expect(store.shouldCompact()).toBe(false);
    await store.appendPut(record('next-2'), 3);
    await store.appendPut(record('next-3'), 3);
    expect(store.shouldCompact()).toBe(true);
  } finally {
    await store.close();
    fs.rmSync(directory, { recursive: true, force: true });
  }
});

it('serializes concurrent appends, drops and compaction in call order', async () => {
  const directory = fs.mkdtempSync(path.join(os.tmpdir(), 'journal-order-'));
  const store = await JournalStore.open({ directory, compactAtBytes: 100_000 });
  const record = (requestId: string): AdmissionRecord => ({
    requestId,
    kind: 'session',
    canonicalHash: 'fixture',
    owner: null,
    workerIncarnation: null,
    configVersion: 1,
    lookup: {
      lookupKind: 'session',
      session: { state: 'closed' },
    } as AdmissionRecord['lookup'],
    reservations: {},
    version: 3,
    phase: 'terminal',
    requestIdTimestamp: 1,
    admittedAt: 1,
    lifecycleResolvedAt: 2,
    reservationsReleased: true,
  });
  try {
    const a = record('a');
    const b = record('b');
    const c = record('c');
    await store.appendPut(a, 2);
    const results = await Promise.allSettled([
      store.compact([a, b], 3),
      store.appendPut(c, 3),
      store.appendDrop(['b'], 3),
    ]);
    expect(results.every((result) => result.status === 'fulfilled')).toBe(true);
  } finally {
    await store.close();
  }
  const reopened = await JournalStore.open({ directory });
  try {
    const ids = reopened.loaded.records.map((item) => item.requestId);
    expect(ids).toEqual(['a', 'c']);
    expect(new Set(ids).size).toBe(ids.length);
  } finally {
    await reopened.close();
    fs.rmSync(directory, { recursive: true, force: true });
  }
});

it('opens one append handle for concurrent first appends', async () => {
  const directory = fs.mkdtempSync(path.join(os.tmpdir(), 'journal-handle-'));
  const record = (requestId: string): AdmissionRecord => ({
    requestId,
    kind: 'session',
    canonicalHash: 'fixture',
    owner: null,
    workerIncarnation: null,
    configVersion: 1,
    lookup: {
      lookupKind: 'session',
      session: { state: 'closed' },
    } as AdmissionRecord['lookup'],
    reservations: {},
    version: 3,
    phase: 'terminal',
    requestIdTimestamp: 1,
    admittedAt: 1,
    lifecycleResolvedAt: 2,
    reservationsReleased: true,
  });
  const open = vi.spyOn(fs.promises, 'open');
  const store = await JournalStore.open({
    directory,
    maxJournalBytes: 1_000_000,
  });
  try {
    await Promise.all(
      Array.from({ length: 8 }, (_, index) =>
        store.appendPut(record(String(index)), 2),
      ),
    );
    const journalOpens = open.mock.calls.filter((call) =>
      String(call[0]).endsWith('journal.log'),
    );
    expect(journalOpens).toHaveLength(1);
    // No O_APPEND: rollback after a failed append must restore the proven
    // length through this same verified handle, and an append-only handle
    // cannot be truncated on Windows. Writes are positioned at the proven
    // byte count instead; serialization plus the owner-only DACL make the
    // position exact.
    expect(journalOpens[0]?.[1]).toBe(
      fs.constants.O_WRONLY |
        fs.constants.O_CREAT |
        (process.platform === 'win32' ? 0 : (fs.constants.O_NOFOLLOW ?? 0)),
    );
    expect(journalOpens[0]?.[2]).toBe(0o600);
  } finally {
    open.mockRestore();
    await store.close();
    fs.rmSync(directory, { recursive: true, force: true });
  }
});

it('keeps later appends working after one append fails before sync', async () => {
  const directory = fs.mkdtempSync(path.join(os.tmpdir(), 'journal-failure-'));
  const record = (requestId: string): AdmissionRecord => ({
    requestId,
    kind: 'session',
    canonicalHash: 'fixture',
    owner: null,
    workerIncarnation: null,
    configVersion: 1,
    lookup: {
      lookupKind: 'session',
      session: { state: 'closed' },
    } as AdmissionRecord['lookup'],
    reservations: {},
    version: 3,
    phase: 'terminal',
    requestIdTimestamp: 1,
    admittedAt: 1,
    lifecycleResolvedAt: 2,
    reservationsReleased: true,
  });
  let failOnce = true;
  const store = await JournalStore.open({
    directory,
    beforeSync: () => {
      if (!failOnce) return;
      failOnce = false;
      throw new Error('injected sync failure');
    },
  });
  try {
    await expect(store.appendPut(record('failed'), 2)).rejects.toThrow();
    await store.appendPut(record('after'), 3);
  } finally {
    await store.close();
  }
  const reopened = await JournalStore.open({ directory });
  try {
    const ids = reopened.loaded.records.map((item) => item.requestId);
    expect(ids).toContain('after');
    expect(ids.filter((id) => id === 'after')).toHaveLength(1);
    expect(ids.filter((id) => id === 'failed').length).toBeLessThanOrEqual(1);
  } finally {
    await reopened.close();
    fs.rmSync(directory, { recursive: true, force: true });
  }
});

describe('installation lock ownership', () => {
  const CANDIDATE_COUNT = 16;

  const identityOf = (directory: string) => {
    const canonical = fs.realpathSync(directory);
    const stats = fs.statSync(canonical);
    const identity =
      Number.isInteger(stats.dev) &&
      Number.isInteger(stats.ino) &&
      stats.ino !== 0
        ? `dev:${stats.dev}:ino:${stats.ino}`
        : process.platform === 'win32' || process.platform === 'darwin'
          ? canonical.toLowerCase()
          : canonical;
    const ports: number[] = [];
    for (let salt = 0; ports.length < CANDIDATE_COUNT; salt += 1) {
      const digest = createHash('sha256')
        .update(`${salt}:${identity}`)
        .digest()
        .readUInt32BE(0);
      const port = 20_000 + (digest % 20_000);
      if (!ports.includes(port)) ports.push(port);
    }
    return {
      ports,
      identityHash: createHash('sha256')
        .update(identity)
        .digest('hex')
        .slice(0, 32),
    };
  };

  const record = (requestId: string): AdmissionRecord => ({
    requestId,
    kind: 'session',
    canonicalHash: 'fixture',
    owner: null,
    workerIncarnation: null,
    configVersion: 1,
    lookup: {
      lookupKind: 'session',
      session: { state: 'closed' },
    } as AdmissionRecord['lookup'],
    reservations: {},
    version: 3,
    phase: 'terminal',
    requestIdTimestamp: 1,
    admittedAt: 1,
    lifecycleResolvedAt: 2,
    reservationsReleased: true,
  });

  const bindPort = (port: number): Promise<Socket> =>
    new Promise((resolve, reject) => {
      const socket = createSocket('udp4');
      const failed = (error: Error): void => reject(error);
      socket.once('error', failed);
      socket.bind({ port, address: '127.0.0.1', exclusive: true }, () => {
        socket.off('error', failed);
        resolve(socket);
      });
    });

  const closePort = (socket: Socket): Promise<void> =>
    new Promise((resolve) => {
      try {
        socket.close(() => resolve());
      } catch {
        resolve();
      }
    });

  const fakeOwner = async (
    port: number,
    identityHash: string,
    instanceId: string,
    openedAt: number,
  ): Promise<Socket> => {
    const socket = await bindPort(port);
    socket.on('message', (message, remote) => {
      if (message.toString('utf8') !== 'JOURNAL-OWNER-PROBE') return;
      socket.send(
        `JOURNAL-OWNER ${identityHash} ${instanceId} ${openedAt}`,
        remote.port,
        '127.0.0.1',
      );
    });
    return socket;
  };

  const lockPort = (directory: string): number =>
    (
      JSON.parse(
        fs.readFileSync(path.join(directory, 'journal.lock'), 'utf8'),
      ) as { port: number }
    ).port;

  it('skips an unrelated occupant instead of reporting it as the owner', async () => {
    const directory = fs.mkdtempSync(path.join(os.tmpdir(), 'journal-lock-'));
    const { ports } = identityOf(directory);
    const occupant = await bindPort(ports[0]!);
    try {
      const store = await JournalStore.open({ directory });
      try {
        expect(lockPort(directory)).toBe(ports[1]);
      } finally {
        await store.close();
      }
    } finally {
      await closePort(occupant);
      fs.rmSync(directory, { recursive: true, force: true });
    }
  });

  it('refuses a freed lower candidate while a live owner holds a higher one', async () => {
    const directory = fs.mkdtempSync(path.join(os.tmpdir(), 'journal-lock-'));
    const { ports } = identityOf(directory);
    const blocking = await Promise.all(ports.slice(0, 3).map(bindPort));
    const owner = await JournalStore.open({ directory });
    try {
      expect(lockPort(directory)).toBe(ports[3]);
      await closePort(blocking[0]!);
      const refusal = await JournalStore.open({ directory }).catch(
        (error: unknown) => error,
      );
      expect(refusal).toMatchObject({
        code: 'installation-locked',
        detail: expect.objectContaining({ port: ports[3] }),
      });
      expect(['in-process-owner', 'owner-elsewhere']).toContain(
        (refusal as { detail: { reason: string } }).detail.reason,
      );
      // The refused opener never claimed the freed candidate.
      const reclaimed = await bindPort(ports[0]!);
      await closePort(reclaimed);
      await owner.appendPut(record('still-owned'), 2);
      expect(
        fs.readFileSync(path.join(directory, 'journal.log'), 'utf8'),
      ).toContain('still-owned');
    } finally {
      await owner.close();
      for (const socket of blocking.slice(1)) await closePort(socket);
      fs.rmSync(directory, { recursive: true, force: true });
    }
  });

  it('refuses a second opener in the same process', async () => {
    const directory = fs.mkdtempSync(path.join(os.tmpdir(), 'journal-lock-'));
    const owner = await JournalStore.open({ directory });
    try {
      await expect(JournalStore.open({ directory })).rejects.toMatchObject({
        code: 'installation-locked',
        detail: expect.objectContaining({ reason: 'in-process-owner' }),
      });
    } finally {
      await owner.close();
      fs.rmSync(directory, { recursive: true, force: true });
    }
  });

  it('reserves ownership before the first opener binds', async () => {
    const directory = fs.mkdtempSync(path.join(os.tmpdir(), 'journal-lock-'));
    let reachedBind: () => void = () => undefined;
    let releaseBind: () => void = () => undefined;
    const atBind = new Promise<void>((resolve) => {
      reachedBind = resolve;
    });
    const barrier = new Promise<void>((resolve) => {
      releaseBind = resolve;
    });
    const first = JournalStore.open({
      directory,
      beforeLockBind: () => {
        reachedBind();
        return barrier;
      },
    });
    try {
      await Promise.race([atBind, first]);
      const contender = await JournalStore.open({ directory }).then(
        async (store) => {
          await store.close();
          return null;
        },
        (error: unknown) => error,
      );
      expect(contender).toMatchObject({
        code: 'installation-locked',
        detail: expect.objectContaining({ reason: 'in-process-owner' }),
      });
      releaseBind();
      await first;
    } finally {
      releaseBind();
      try {
        await (await first.catch(() => null))?.close();
      } finally {
        fs.rmSync(directory, { recursive: true, force: true });
      }
    }
  });

  it('keeps exactly one owner when two openers start together', async () => {
    const directory = fs.mkdtempSync(path.join(os.tmpdir(), 'journal-lock-'));
    let release: () => void = () => undefined;
    const barrier = new Promise<void>((resolve) => {
      release = resolve;
    });
    const attempts = [
      JournalStore.open({ directory, beforeLockBind: () => barrier }),
      JournalStore.open({ directory, beforeLockBind: () => barrier }),
    ];
    release();
    const settled = await Promise.allSettled(attempts);
    const opened = settled.filter(
      (result): result is PromiseFulfilledResult<JournalStore> =>
        result.status === 'fulfilled',
    );
    const refused = settled.filter(
      (result): result is PromiseRejectedResult => result.status === 'rejected',
    );
    try {
      expect(opened).toHaveLength(1);
      expect(refused).toHaveLength(1);
      expect((refused[0]!.reason as { code?: string }).code).toBe(
        'installation-locked',
      );
      const winner = opened[0]!.value;
      try {
        await winner.appendPut(record('winner'), 2);
        expect(
          fs.readFileSync(path.join(directory, 'journal.log'), 'utf8'),
        ).toContain('winner');
        const locks = fs
          .readdirSync(directory)
          .filter((name) => name === 'journal.lock');
        expect(locks).toHaveLength(1);
      } finally {
        await winner.close();
      }
    } finally {
      fs.rmSync(directory, { recursive: true, force: true });
    }
  });

  it('skips an occupant that answers with a foreign identity', async () => {
    const directory = fs.mkdtempSync(path.join(os.tmpdir(), 'journal-lock-'));
    const { ports } = identityOf(directory);
    const foreign = await fakeOwner(ports[0]!, 'f'.repeat(32), 'foreign', 1);
    try {
      const store = await JournalStore.open({ directory });
      try {
        expect(lockPort(directory)).toBe(ports[1]);
      } finally {
        await store.close();
      }
    } finally {
      await closePort(foreign);
      fs.rmSync(directory, { recursive: true, force: true });
    }
  });

  it('refuses when an occupant answers with our identity and another instance', async () => {
    const directory = fs.mkdtempSync(path.join(os.tmpdir(), 'journal-lock-'));
    const { ports, identityHash } = identityOf(directory);
    const impostor = await fakeOwner(ports[0]!, identityHash, 'elsewhere', 1);
    try {
      await expect(JournalStore.open({ directory })).rejects.toMatchObject({
        code: 'installation-locked',
        detail: expect.objectContaining({
          reason: 'owner-elsewhere',
          port: ports[0],
        }),
      });
    } finally {
      await closePort(impostor);
      fs.rmSync(directory, { recursive: true, force: true });
    }
  });

  it('reports an unverified occupant rather than claiming ownership', async () => {
    const directory = fs.mkdtempSync(path.join(os.tmpdir(), 'journal-lock-'));
    const { ports } = identityOf(directory);
    const occupants = await Promise.all(ports.map(bindPort));
    try {
      await expect(JournalStore.open({ directory })).rejects.toMatchObject({
        code: 'installation-locked',
        detail: expect.objectContaining({ reason: 'unverified-occupant' }),
      });
    } finally {
      for (const socket of occupants) await closePort(socket);
      fs.rmSync(directory, { recursive: true, force: true });
    }
  });

  it('ignores malformed probes and keeps answering real ones', async () => {
    const directory = fs.mkdtempSync(path.join(os.tmpdir(), 'journal-lock-'));
    const { identityHash } = identityOf(directory);
    const store = await JournalStore.open({ directory });
    const port = lockPort(directory);
    const client = createSocket('udp4');
    try {
      await new Promise<void>((resolve) => {
        client.send('x'.repeat(4096), port, '127.0.0.1', () => resolve());
      });
      const answer = await new Promise<string>((resolve, reject) => {
        const timer = setTimeout(
          () => reject(new Error('owner did not answer')),
          2_000,
        );
        client.once('message', (message) => {
          clearTimeout(timer);
          resolve(message.toString('utf8'));
        });
        client.send('JOURNAL-OWNER-PROBE', port, '127.0.0.1');
      });
      expect(answer.startsWith(`JOURNAL-OWNER ${identityHash} `)).toBe(true);
      await store.appendPut(record('after-probe'), 2);
    } finally {
      client.close();
      await store.close();
      fs.rmSync(directory, { recursive: true, force: true });
    }
  });
});

if (process.platform !== 'win32') {
  it('tightens an owned loose POSIX journal directory and file to the private modes', async () => {
    const parent = fs.mkdtempSync(path.join(os.tmpdir(), 'journal-private-'));
    const directory = path.join(parent, 'state');
    fs.mkdirSync(directory, { mode: 0o755 });
    fs.writeFileSync(path.join(directory, 'journal.log'), '', { mode: 0o644 });
    const store = await JournalStore.open({ directory });
    try {
      expect(fs.statSync(directory).mode & 0o777).toBe(0o700);
      expect(
        fs.statSync(path.join(directory, 'journal.log')).mode & 0o777,
      ).toBe(0o600);
    } finally {
      await store.close();
      fs.rmSync(parent, { recursive: true, force: true });
    }
  });

  it('refuses a symlink journal path instead of following it', async () => {
    const directory = fs.mkdtempSync(path.join(os.tmpdir(), 'journal-link-'));
    const outside = path.join(directory, 'outside');
    fs.writeFileSync(outside, '');
    fs.symlinkSync(outside, path.join(directory, 'journal.log'));
    await expect(JournalStore.open({ directory })).rejects.toMatchObject({
      code: 'corrupt-journal',
    });
    fs.rmSync(directory, { recursive: true, force: true });
  });
}

function f7Record(requestId: string): AdmissionRecord {
  return {
    requestId,
    kind: 'session',
    canonicalHash: 'fixture',
    owner: null,
    workerIncarnation: null,
    configVersion: 1,
    lookup: {
      lookupKind: 'session',
      session: { state: 'closed' },
    } as AdmissionRecord['lookup'],
    reservations: {},
    version: 3,
    phase: 'terminal',
    requestIdTimestamp: 1,
    admittedAt: 1,
    lifecycleResolvedAt: 2,
    reservationsReleased: true,
  };
}

describe('F7 append failure rollback', () => {
  it('rolls a partially written frame back so a later append and reopen stay consistent', async () => {
    const directory = fs.mkdtempSync(
      path.join(os.tmpdir(), 'journal-f7-partial-'),
    );
    const store = await JournalStore.open({ directory });
    const probeHandle = await fs.promises.open(
      path.join(directory, 'probe'),
      'w',
    );
    await probeHandle.close();
    interface PatchableFileHandle {
      write: (...args: never[]) => unknown;
      truncate: () => Promise<void>;
    }
    const FileHandle = probeHandle.constructor as unknown as {
      prototype: PatchableFileHandle;
    };
    const originalWrite = FileHandle.prototype.write;
    let failWrite = true;
    const patchedWrite = function (
      this: PatchableFileHandle,
      ...args: unknown[]
    ): unknown {
      if (failWrite) {
        failWrite = false;
        return Promise.reject(new Error('injected write failure'));
      }
      return Reflect.apply(
        originalWrite,
        this,
        args as Parameters<typeof originalWrite>,
      );
    } as typeof originalWrite;
    try {
      // The proven append must land before the injection is armed.
      FileHandle.prototype.write = originalWrite;
      await store.appendPut(f7Record('proven'), 2);
      FileHandle.prototype.write = patchedWrite;
      await expect(store.appendPut(f7Record('torn'), 3)).rejects.toMatchObject({
        code: 'sync-failed',
      });
      FileHandle.prototype.write = originalWrite;
      await store.appendPut(f7Record('after'), 4);
    } finally {
      FileHandle.prototype.write = originalWrite;
      await store.close();
    }
    const reopened = await JournalStore.open({ directory });
    try {
      const ids = reopened.loaded.records.map((item) => item.requestId);
      expect(ids).toContain('proven');
      expect(ids).toContain('after');
      // The rolled-back frame must not survive in any form: no torn bytes may
      // reappear as a record, and no copy of it may sit past the proven length.
      expect(ids.filter((id) => id === 'torn')).toHaveLength(0);
    } finally {
      await reopened.close();
      fs.rmSync(directory, { recursive: true, force: true });
    }
  });

  it('poisons further writes when the rollback itself cannot be proven', async () => {
    const directory = fs.mkdtempSync(
      path.join(os.tmpdir(), 'journal-f7-poison-'),
    );
    const store = await JournalStore.open({ directory });
    const probeHandle = await fs.promises.open(
      path.join(directory, 'probe'),
      'w',
    );
    await probeHandle.close();
    interface PatchableFileHandle {
      write: (...args: never[]) => unknown;
      truncate: () => Promise<void>;
    }
    const FileHandle = probeHandle.constructor as unknown as {
      prototype: PatchableFileHandle;
    };
    const originalWrite = FileHandle.prototype.write;
    const originalTruncate = FileHandle.prototype.truncate;
    let failWrite = true;
    FileHandle.prototype.write = function (
      this: PatchableFileHandle,
      ...args: unknown[]
    ): unknown {
      if (failWrite) {
        failWrite = false;
        return Promise.reject(new Error('injected write failure'));
      }
      return Reflect.apply(
        originalWrite,
        this,
        args as Parameters<typeof originalWrite>,
      );
    } as typeof originalWrite;
    FileHandle.prototype.truncate = function (): Promise<void> {
      return Promise.reject(new Error('injected rollback failure'));
    } as typeof originalTruncate;
    try {
      await expect(
        store.appendPut(f7Record('doomed'), 2),
      ).rejects.toMatchObject({ code: 'sync-failed' });
      // The rollback could not be proven, so every later write must refuse
      // rather than frame new bytes against an unknown tail.
      await expect(store.appendPut(f7Record('later'), 3)).rejects.toMatchObject(
        { code: 'writes-poisoned' },
      );
      // Compaction is itself a write: it must refuse before the descriptor
      // closes or any replacement exists, leaving the journal bytes exactly
      // as they were.
      const journalFile = fs
        .readdirSync(directory)
        .find((name) => name.startsWith('journal'));
      expect(journalFile).toBeDefined();
      const bytesBefore = fs.readFileSync(
        path.join(directory, journalFile as string),
      );
      await expect(
        store.compact([f7Record('doomed')], 4),
      ).rejects.toMatchObject({ code: 'writes-poisoned' });
      expect(
        fs.readFileSync(path.join(directory, journalFile as string)),
      ).toEqual(bytesBefore);
    } finally {
      FileHandle.prototype.write = originalWrite;
      FileHandle.prototype.truncate = originalTruncate;
      await store.close().catch(() => undefined);
      fs.rmSync(directory, { recursive: true, force: true });
    }
  });

  it('rolls back a complete frame when beforeSync fails after the write', async () => {
    const directory = fs.mkdtempSync(
      path.join(os.tmpdir(), 'journal-f7-beforesync-'),
    );
    let failOnce = true;
    const store = await JournalStore.open({
      directory,
      beforeSync: () => {
        if (!failOnce) return;
        failOnce = false;
        throw new Error('injected beforeSync failure');
      },
    });
    try {
      await expect(
        store.appendPut(f7Record('unsynced'), 2),
      ).rejects.toMatchObject({ code: 'sync-failed' });
      await store.appendPut(f7Record('committed'), 3);
    } finally {
      await store.close();
    }
    const reopened = await JournalStore.open({ directory });
    try {
      const ids = reopened.loaded.records.map((item) => item.requestId);
      expect(ids).toContain('committed');
      // beforeSync fires after the frame is fully written, so rollback is the
      // only thing standing between this frame and a false durable read.
      expect(ids.filter((id) => id === 'unsynced')).toHaveLength(0);
    } finally {
      await reopened.close();
      fs.rmSync(directory, { recursive: true, force: true });
    }
  });
});
