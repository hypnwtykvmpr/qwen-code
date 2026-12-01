// @vitest-environment node
import { createHash } from 'node:crypto';
import { mkdtemp, readFile, rm, stat, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import path from 'node:path';

import { afterEach, describe, expect, it } from 'vitest';

import type {
  BorrowedFileSink,
  BorrowedFileSource,
} from './endpoint-borrow-contract.js';
import type {
  EndpointBinding,
  EndpointIdentityBackend,
} from './endpoint-contract.js';
import {
  CopyTransfer,
  type CopyBorrower,
  type CopyTransferInput,
} from './copy.js';
import { createNodeFileEndpointBackend } from './file-backend.js';
import { createDefaultLimits } from './limits.js';
import type { Owner, StreamRef } from './types.js';

const dirs: string[] = [];
const owner: Owner = {
  hostId: 'h',
  brokerInstance: 'b',
  sessionId: 's',
  generation: 1,
};

async function tempDir(): Promise<string> {
  const directory = await mkdtemp(path.join(tmpdir(), 'node-repl-copy-'));
  dirs.push(directory);
  return directory;
}

afterEach(async () => {
  for (const directory of dirs.splice(0)) {
    await rm(directory, { recursive: true, force: true });
  }
});

function identity(): EndpointIdentityBackend {
  let next = 1;
  return {
    clock: () => ({
      capability: { kind: 'monotonic', suspendAware: true },
      nowMs: () => 1_000,
    }),
    open: async (): Promise<EndpointBinding> => ({
      workerIncarnation: 'w',
      streamNumber: next++,
    }),
    release: async () => true,
  };
}

function stream(direction: 'out' | 'in', endpointId: string): StreamRef {
  return {
    owner,
    workerIncarnation: 'w',
    operationId: null,
    endpointId,
    streamNumber: 7,
    kind: direction === 'out' ? 'file-source' : 'file-sink',
    direction,
    media: 'bytes',
    halfClose: 'unsupported',
    finalOffset: null,
  };
}

describe('CopyTransfer', () => {
  it('copies a 1 MiB path to a path byte-exactly with a digest and two stream refs', async () => {
    const directory = await tempDir();
    const payload = Buffer.alloc(1_048_576);
    for (let index = 0; index < payload.length; index++)
      payload[index] = index % 251;
    await writeFile(path.join(directory, 'input.bin'), payload);
    const copy = new CopyTransfer({
      operationId: 'op.test',
      requestId: 'r1.1000.abc',
      session: 'session',
      owner,
      cwd: directory,
      spec: {
        source: { path: 'input.bin' },
        sink: { path: 'output.bin' },
        hash: 'sha-256',
      },
      limits: createDefaultLimits(),
      deadlineNativeMs: () => 1_000_000,
      signal: new AbortController().signal,
      nowMs: () => 1_000,
      files: createNodeFileEndpointBackend({ nowMs: () => 1_000 }),
      identity: identity(),
      borrower: null,
    });
    expect(await copy.open()).toBeNull();
    const result = await copy.pump();
    expect(result.error).toBeNull();
    expect(result.bytes).toBe(payload.length);
    expect(result.streams.map((item) => item.kind).sort()).toEqual([
      'file-sink',
      'file-source',
    ]);
    expect(await copy.commitOwned(1_000_000)).toBeNull();
    expect(copy.result.digest).toEqual({
      algorithm: 'sha-256',
      hex: createHash('sha256').update(payload).digest('hex'),
    });
    await copy.release(1_000_000);
    expect(
      (await readFile(path.join(directory, 'output.bin'))).equals(payload),
    ).toBe(true);
  });

  it('refuses a same-file source and sink without truncating', async () => {
    const directory = await tempDir();
    const payload = Buffer.from('do not truncate');
    await writeFile(path.join(directory, 'same.bin'), payload);
    const copy = new CopyTransfer({
      operationId: 'op.test',
      requestId: 'r1.1000.abc',
      session: 'session',
      owner,
      cwd: directory,
      spec: {
        source: { path: 'same.bin' },
        sink: { path: 'same.bin', overwrite: true },
      },
      limits: createDefaultLimits(),
      deadlineNativeMs: () => 1_000_000,
      signal: new AbortController().signal,
      nowMs: () => 1_000,
      files: createNodeFileEndpointBackend({ nowMs: () => 1_000 }),
      identity: identity(),
      borrower: null,
    });
    const error = await copy.open();
    expect(error?.code).toBe('ARGUMENT_INVALID');
    await copy.release(1_000_000);
    expect(
      (await readFile(path.join(directory, 'same.bin'))).equals(payload),
    ).toBe(true);
  });

  it('cancels an owned sink into a retained partial without a target', async () => {
    const directory = await tempDir();
    await writeFile(path.join(directory, 'input.bin'), 'payload');
    const copy = new CopyTransfer({
      operationId: 'op.test',
      requestId: 'r1.1000.abc',
      session: 'session',
      owner,
      cwd: directory,
      spec: { source: { path: 'input.bin' }, sink: { path: 'output.bin' } },
      limits: createDefaultLimits(),
      deadlineNativeMs: () => 1_000_000,
      signal: new AbortController().signal,
      nowMs: () => 1_000,
      files: createNodeFileEndpointBackend({ nowMs: () => 1_000 }),
      identity: identity(),
      borrower: null,
    });
    expect(await copy.open()).toBeNull();
    await copy.cancelOwned(1_000_000);
    await copy.release(1_000_000);
    await expect(
      stat(path.join(directory, 'output.bin')),
    ).rejects.toMatchObject({
      code: 'ENOENT',
    });
  });

  it.each(['file', 'pipe'])(
    'copies from a borrowed %s source into an owned sink and releases the borrow',
    async (kind) => {
      const directory = await tempDir();
      const payload = Buffer.from('borrowed source bytes');
      let cursor = 0;
      const released: string[] = [];
      const borrowed: BorrowedFileSource = {
        kind: 'source',
        settleIo: async () => ({
          complete: true,
          certainty: 'proved',
          pending: [],
        }),
        stream: {
          ...stream('out', 'ep.source'),
          kind: kind === 'pipe' ? 'pipe' : 'file-source',
        },
        path: kind === 'pipe' ? null : path.join(directory, 'live.bin'),
        identity:
          kind === 'pipe' ? null : { kind: 'posix', device: '1', inode: '2' },
        signal: new AbortController().signal,
        offset: () => cursor,
        read: async ({ maxBytes }) => {
          const bytes = payload.subarray(cursor, cursor + maxBytes);
          cursor += bytes.byteLength;
          return { bytes, eof: cursor >= payload.byteLength };
        },
        release: async () => {
          released.push('source');
          return { complete: true, certainty: 'proved', pending: [] };
        },
      };
      const borrower: CopyBorrower = {
        borrow: async () => ({ ok: true, result: borrowed }),
      };
      const copy = new CopyTransfer({
        operationId: 'op.test',
        requestId: 'r1.1000.abc',
        session: 'session',
        owner,
        cwd: directory,
        spec: {
          source: { stream: borrowed.stream },
          sink: { path: 'out.bin' },
        },
        limits: createDefaultLimits(),
        deadlineNativeMs: () => 1_000_000,
        signal: new AbortController().signal,
        nowMs: () => 1_000,
        files: createNodeFileEndpointBackend({ nowMs: () => 1_000 }),
        identity: identity(),
        borrower,
      });
      expect(await copy.open()).toBeNull();
      const result = await copy.pump();
      expect(result.error).toBeNull();
      expect(await copy.commitOwned(1_000_000)).toBeNull();
      await copy.release(1_000_000);
      expect(
        (await readFile(path.join(directory, 'out.bin'))).equals(payload),
      ).toBe(true);
      expect(released).toEqual(['source']);
    },
  );

  it.each(['file', 'pipe'])(
    'writes into a borrowed %s sink without committing or closing it',
    async (kind) => {
      const directory = await tempDir();
      await writeFile(path.join(directory, 'input.bin'), 'owned source');
      const written: Buffer[] = [];
      const released: string[] = [];
      let cursor = 0;
      const borrowed: BorrowedFileSink = {
        kind: 'sink',
        stream: {
          ...stream('in', 'ep.sink'),
          kind: kind === 'pipe' ? 'pipe' : 'file-sink',
        },
        path:
          kind === 'pipe' ? null : path.join(directory, 'borrowed-target.bin'),
        signal: new AbortController().signal,
        offset: () => cursor,
        writtenOffset: () => cursor,
        settleIo: async () => ({
          complete: true,
          certainty: 'proved',
          pending: [],
        }),
        write: async ({ offset, bytes }) => {
          cursor = offset + bytes.byteLength;
          written.push(Buffer.from(bytes));
          return {
            kind: 'accepted',
            acceptedBytes: bytes.byteLength,
            writtenBytes: cursor,
            nextOffset: cursor,
            continued: false,
          };
        },
        release: async () => {
          released.push('sink');
          return { complete: true, certainty: 'proved', pending: [] };
        },
      };
      const borrower: CopyBorrower = {
        borrow: async () => ({ ok: true, result: borrowed }),
      };
      const copy = new CopyTransfer({
        operationId: 'op.test',
        requestId: 'r1.1000.abc',
        session: 'session',
        owner,
        cwd: directory,
        spec: {
          source: { path: 'input.bin' },
          sink: { stream: borrowed.stream },
        },
        limits: createDefaultLimits(),
        deadlineNativeMs: () => 1_000_000,
        signal: new AbortController().signal,
        nowMs: () => 1_000,
        files: createNodeFileEndpointBackend({ nowMs: () => 1_000 }),
        identity: identity(),
        borrower,
      });
      expect(await copy.open()).toBeNull();
      const result = await copy.pump();
      expect(result.error).toBeNull();
      expect(Buffer.concat(written).toString()).toBe('owned source');
      await copy.release(1_000_000);
      expect(released).toEqual(['sink']);
      await expect(
        stat(path.join(directory, 'borrowed-target.bin')),
      ).rejects.toMatchObject({
        code: 'ENOENT',
      });
    },
  );

  it('surfaces a retained-source borrow refusal', async () => {
    const directory = await tempDir();
    await writeFile(path.join(directory, 'input.bin'), 'x');
    const borrower: CopyBorrower = {
      borrow: async () => ({
        ok: false,
        error: {
          code: 'CONSUMER_MODE_CONFLICT',
          phase: 'admission',
          message: 'a retained source is not borrowable',
          retryable: false,
          certainty: 'proved',
        },
      }),
    };
    const copy = new CopyTransfer({
      operationId: 'op.test',
      requestId: 'r1.1000.abc',
      session: 'session',
      owner,
      cwd: directory,
      spec: {
        source: { stream: stream('out', 'ep.source') },
        sink: { path: 'out.bin' },
      },
      limits: createDefaultLimits(),
      deadlineNativeMs: () => 1_000_000,
      signal: new AbortController().signal,
      nowMs: () => 1_000,
      files: createNodeFileEndpointBackend({ nowMs: () => 1_000 }),
      identity: identity(),
      borrower,
    });
    expect((await copy.open())?.code).toBe('CONSUMER_MODE_CONFLICT');
  });
});

describe('CopyTransfer corrections', () => {
  function input(
    overrides: Partial<CopyTransferInput> = {},
  ): CopyTransferInput {
    return {
      operationId: 'owned-copy',
      requestId: 'request-copy',
      session: 'session',
      owner,
      cwd: '.',
      spec: { source: { path: 'input' }, sink: { path: 'output' } },
      limits: createDefaultLimits(),
      deadlineNativeMs: () => 100_000,
      signal: new AbortController().signal,
      nowMs: () => 1_000,
      files: createNodeFileEndpointBackend({ nowMs: () => 1_000 }),
      identity: identity(),
      borrower: null,
      ...overrides,
    };
  }

  it.each([2, 4])(
    'reports %i late proved borrowed bytes without replay or premature discard',
    async (lateBytes) => {
      const directory = await tempDir();
      let offset = 5;
      let writes = 0;
      const source: BorrowedFileSource = {
        kind: 'source',
        stream: stream('out', 'source'),
        path: path.join(directory, 'source'),
        identity: { kind: 'unknown' },
        signal: new AbortController().signal,
        offset: () => 0,
        settleIo: async () => ({
          complete: true,
          certainty: 'proved',
          pending: [],
        }),
        read: async () => ({ bytes: Uint8Array.of(1, 2, 3, 4), eof: true }),
        release: async () => ({
          complete: true,
          certainty: 'proved',
          pending: [],
        }),
      };
      const sink: BorrowedFileSink = {
        kind: 'sink',
        stream: stream('in', 'sink'),
        path: path.join(directory, 'sink'),
        signal: new AbortController().signal,
        offset: () => offset,
        writtenOffset: () => offset,
        settleIo: async () => ({
          complete: true,
          certainty: 'proved',
          pending: [],
        }),
        write: async () => {
          writes++;
          return {
            kind: 'rejected',
            acceptedBytes: 0,
            writtenBytes: 5,
            certainty: 'uncertain',
            error: {
              code: 'DEADLINE_EXPIRED',
              phase: 'write',
              message: 'pending',
              retryable: false,
              certainty: 'uncertain',
            },
          };
        },
        release: async () => {
          offset = 5 + lateBytes;
          return { complete: true, certainty: 'proved', pending: [] };
        },
      };
      const copy = new CopyTransfer(
        input({
          spec: {
            source: { stream: source.stream },
            sink: { stream: sink.stream },
          },
          borrower: {
            borrow: async (request) => ({
              ok: true,
              result: request.direction === 'out' ? source : sink,
            }),
          },
        }),
      );
      expect(await copy.open()).toBeNull();
      expect((await copy.pump()).error?.code).toBe('DEADLINE_EXPIRED');
      expect(copy.consumed).toBe(4);
      expect(copy.bytes).toBe(0);
      expect(copy.discarded).toBe(0);
      expect(await copy.release(100_000)).toMatchObject({ complete: true });
      expect(copy.bytes).toBe(lateBytes);
      expect(copy.discarded).toBe(4 - lateBytes);
      expect(copy.result.digest).toBeNull();
      expect(writes).toBe(1);
    },
  );

  it('retains an uncertain identity open until a later release proves absence', async () => {
    let releases = 0;
    const copy = new CopyTransfer(
      input({
        identity: {
          ...identity(),
          open: async () => {
            throw {
              code: 'DEADLINE_EXPIRED',
              phase: 'admission',
              message: 'reply lost',
              retryable: false,
            };
          },
          release: async () => ++releases > 1,
        },
      }),
    );
    expect((await copy.open())?.code).toBe('DEADLINE_EXPIRED');
    expect(copy.cleanup).toEqual(['identity:copy.owned-copy.source']);
    expect(releases).toBe(1);
    expect(await copy.release(100_000)).toMatchObject({
      complete: true,
      pending: [],
    });
    expect(releases).toBe(2);
  });

  it('keeps a failed late file open and its identity until file cleanup completes', async () => {
    let reconciliations = 0;
    let releases = 0;
    const base = createNodeFileEndpointBackend({ nowMs: () => 1_000 });
    const copy = new CopyTransfer(
      input({
        files: {
          capabilities: () => base.capabilities(),
          targetIdentity: (options) => base.targetIdentity(options),
          openSink: (options) => base.openSink(options),
          openSource: async () => {
            throw {
              code: 'DEADLINE_EXPIRED',
              phase: 'admission',
              message: 'open pending',
              retryable: false,
            };
          },
          cleanupOpen: async () =>
            ++reconciliations > 1
              ? { complete: true, certainty: 'proved', pending: [] }
              : {
                  complete: false,
                  certainty: 'uncertain',
                  pending: ['file-open'],
                },
        },
        identity: {
          ...identity(),
          release: async () => {
            releases++;
            return true;
          },
        },
      }),
    );
    expect((await copy.open())?.code).toBe('DEADLINE_EXPIRED');
    expect(copy.cleanup).toContain('file-open');
    expect(releases).toBe(0);
    expect(await copy.release(100_000)).toMatchObject({
      complete: true,
      pending: [],
    });
    expect(reconciliations).toBe(2);
    expect(releases).toBe(1);
  });

  it('closes the acquired source before releasing its identity when sink open fails', async () => {
    const directory = await tempDir();
    await writeFile(path.join(directory, 'input'), 'payload');
    const order: string[] = [];
    let closes = 0;
    const base = createNodeFileEndpointBackend({ nowMs: () => 1_000 });
    const copy = new CopyTransfer(
      input({
        cwd: directory,
        files: {
          capabilities: () => base.capabilities(),
          targetIdentity: (options) => base.targetIdentity(options),
          cleanupOpen: (options) => base.cleanupOpen(options),
          openSource: async (options) => {
            const source = await base.openSource(options);
            return {
              path: source.path,
              identity: source.identity,
              read: (window) => source.read(window),
              settleIo: (window) => source.settleIo(window),
              close: async (window) => {
                order.push('source-close');
                if (++closes === 1)
                  return {
                    complete: false,
                    certainty: 'uncertain',
                    pending: ['source-close'],
                  };
                return source.close(window);
              },
            };
          },
          openSink: async () => {
            throw {
              code: 'FILE_EXISTS',
              phase: 'admission',
              message: 'already exists',
              retryable: false,
            };
          },
        },
        identity: {
          ...identity(),
          release: async ({ endpointId }) => {
            order.push(endpointId);
            return true;
          },
        },
      }),
    );
    expect((await copy.open())?.code).toBe('FILE_EXISTS');
    expect(order).not.toContain('copy.owned-copy.source');
    expect(await copy.release(100_000)).toMatchObject({
      complete: true,
      pending: [],
    });
    expect(order.lastIndexOf('source-close')).toBeLessThan(
      order.indexOf('copy.owned-copy.source'),
    );
  });

  it('refuses a borrowed sink whose target is the source file', async () => {
    const directory = await tempDir();
    const sourcePath = path.join(directory, 'same.bin');
    await writeFile(sourcePath, 'same file');
    const borrowed: BorrowedFileSink = {
      kind: 'sink',
      stream: stream('in', 'ep.sink'),
      path: sourcePath,
      signal: new AbortController().signal,
      offset: () => 0,
      writtenOffset: () => 0,
      settleIo: async () => ({
        complete: true,
        certainty: 'proved',
        pending: [],
      }),
      write: async ({ offset, bytes }) => ({
        kind: 'accepted',
        acceptedBytes: bytes.byteLength,
        writtenBytes: offset + bytes.byteLength,
        nextOffset: offset + bytes.byteLength,
        continued: false,
      }),
      release: async () => ({
        complete: true,
        certainty: 'proved',
        pending: [],
      }),
    };
    const copy = new CopyTransfer({
      operationId: 'op.test',
      requestId: 'r1.1000.abc',
      session: 'session',
      owner,
      cwd: directory,
      spec: { source: { path: 'same.bin' }, sink: { stream: borrowed.stream } },
      limits: createDefaultLimits(),
      deadlineNativeMs: () => 1_000_000,
      signal: new AbortController().signal,
      nowMs: () => 1_000,
      files: createNodeFileEndpointBackend({ nowMs: () => 1_000 }),
      identity: identity(),
      borrower: { borrow: async () => ({ ok: true, result: borrowed }) },
    });
    expect((await copy.open())?.code).toBe('ARGUMENT_INVALID');
    await copy.release(1_000_000);
  });

  it('releases the identity and reconciles a late open when the file open fails', async () => {
    const directory = await tempDir();
    await writeFile(path.join(directory, 'input.bin'), 'x');
    const released: string[] = [];
    const cleaned: string[] = [];
    const base = createNodeFileEndpointBackend({ nowMs: () => 1_000 });
    const files = {
      capabilities: base.capabilities.bind(base),
      targetIdentity: base.targetIdentity.bind(base),
      cleanupOpen: async (input: { endpointId: string }) => {
        cleaned.push(input.endpointId);
        return { complete: true, certainty: 'proved' as const, pending: [] };
      },
      openSource: async () => {
        throw {
          code: 'FILE_NOT_FOUND',
          phase: 'admission',
          message: 'late open',
          retryable: false,
          certainty: 'proved',
        };
      },
      openSink: base.openSink.bind(base),
    };
    const identityWithLog = {
      ...identity(),
      release: async (input: { endpointId: string }) => {
        released.push(input.endpointId);
        return true;
      },
    };
    const copy = new CopyTransfer({
      operationId: 'op.test',
      requestId: 'r1.1000.abc',
      session: 'session',
      owner,
      cwd: directory,
      spec: { source: { path: 'input.bin' }, sink: { path: 'out.bin' } },
      limits: createDefaultLimits(),
      deadlineNativeMs: () => 1_000_000,
      signal: new AbortController().signal,
      nowMs: () => 1_000,
      files: files as never,
      identity: identityWithLog,
      borrower: null,
    });
    expect((await copy.open())?.code).toBe('FILE_NOT_FOUND');
    expect(cleaned).toHaveLength(1);
    expect(released).toHaveLength(1);
  });

  it('retains a proved rejected prefix and stops without hiding the error', async () => {
    const directory = await tempDir();
    const payload = Buffer.from([1, 2, 3, 4]);
    let reads = 0;
    const source: BorrowedFileSource = {
      kind: 'source',
      settleIo: async () => ({
        complete: true,
        certainty: 'proved',
        pending: [],
      }),
      stream: stream('out', 'ep.source'),
      path: path.join(directory, 'src.bin'),
      identity: { kind: 'posix', device: '1', inode: '2' },
      signal: new AbortController().signal,
      offset: () => 0,
      read: async () => {
        reads += 1;
        if (reads > 1) return { bytes: new Uint8Array(), eof: true };
        return { bytes: payload, eof: true };
      },
      release: async () => ({
        complete: true,
        certainty: 'proved',
        pending: [],
      }),
    };
    const writes: Array<{ offset: number; length: number }> = [];
    let first = true;
    const sink: BorrowedFileSink = {
      kind: 'sink',
      stream: stream('in', 'ep.sink'),
      path: path.join(directory, 'sink.bin'),
      signal: new AbortController().signal,
      offset: () => writes.reduce((total, item) => total + item.length, 0),
      writtenOffset: () =>
        writes.reduce((total, item) => total + item.length, 0),
      settleIo: async () => ({
        complete: true,
        certainty: 'proved',
        pending: [],
      }),
      write: async ({ offset, bytes }) => {
        if (first) {
          first = false;
          writes.push({ offset, length: 2 });
          return {
            kind: 'rejected',
            acceptedBytes: 2,
            writtenBytes: 2,
            certainty: 'proved',
            error: {
              code: 'STREAM_CREDIT_TIMEOUT',
              phase: 'write',
              message: 'slow',
              retryable: false,
              certainty: 'uncertain',
            },
          };
        }
        writes.push({ offset, length: bytes.byteLength });
        return {
          kind: 'accepted',
          acceptedBytes: bytes.byteLength,
          writtenBytes: offset + bytes.byteLength,
          nextOffset: offset + bytes.byteLength,
          continued: false,
        };
      },
      release: async () => ({
        complete: true,
        certainty: 'proved',
        pending: [],
      }),
    };
    const copy = new CopyTransfer({
      operationId: 'op.test',
      requestId: 'r1.1000.abc',
      session: 'session',
      owner,
      cwd: directory,
      spec: {
        source: { stream: source.stream },
        sink: { stream: sink.stream },
      },
      limits: createDefaultLimits(),
      deadlineNativeMs: () => 1_000_000,
      signal: new AbortController().signal,
      nowMs: () => 1_000,
      files: createNodeFileEndpointBackend({ nowMs: () => 1_000 }),
      identity: identity(),
      borrower: {
        borrow: async (input) => ({
          ok: true,
          result: input.direction === 'out' ? source : sink,
        }),
      },
    });
    expect(await copy.open()).toBeNull();
    const result = await copy.pump();
    expect(result.error?.code).toBe('STREAM_CREDIT_TIMEOUT');
    expect(result.bytes).toBe(2);
    expect(copy.discarded).toBe(2);
    expect(writes).toEqual([{ offset: 0, length: 2 }]);
    await copy.release(1_000_000);
  });

  it('retries a read after the deadline is extended', async () => {
    const directory = await tempDir();
    let extended = false;
    let reads = 0;
    const source: BorrowedFileSource = {
      kind: 'source',
      settleIo: async () => ({
        complete: true,
        certainty: 'proved',
        pending: [],
      }),
      stream: stream('out', 'ep.source'),
      path: path.join(directory, 'src.bin'),
      identity: { kind: 'posix', device: '1', inode: '2' },
      signal: new AbortController().signal,
      offset: () => 0,
      read: async () => {
        reads += 1;
        if (reads === 1) {
          extended = true;
          throw {
            code: 'DEADLINE_EXPIRED',
            phase: 'read',
            message: 'expired',
            retryable: false,
            certainty: 'uncertain',
          };
        }
        return { bytes: new Uint8Array(), eof: true };
      },
      release: async () => ({
        complete: true,
        certainty: 'proved',
        pending: [],
      }),
    };
    const sink: BorrowedFileSink = {
      kind: 'sink',
      stream: stream('in', 'ep.sink'),
      path: path.join(directory, 'sink.bin'),
      signal: new AbortController().signal,
      offset: () => 0,
      writtenOffset: () => 0,
      settleIo: async () => ({
        complete: true,
        certainty: 'proved',
        pending: [],
      }),
      write: async ({ offset, bytes }) => ({
        kind: 'accepted',
        acceptedBytes: bytes.byteLength,
        writtenBytes: offset + bytes.byteLength,
        nextOffset: offset + bytes.byteLength,
        continued: false,
      }),
      release: async () => ({
        complete: true,
        certainty: 'proved',
        pending: [],
      }),
    };
    const copy = new CopyTransfer({
      operationId: 'op.test',
      requestId: 'r1.1000.abc',
      session: 'session',
      owner,
      cwd: directory,
      spec: {
        source: { stream: source.stream },
        sink: { stream: sink.stream },
      },
      limits: createDefaultLimits(),
      // The scenario is a read that reports its own expiry, not a one-tick
      // budget: open still performs a real target-identity stat whose latency
      // must not decide the test. The second value only has to be later than
      // the first for the retry to be eligible.
      deadlineNativeMs: () => (extended ? 3_000 : 2_000),
      signal: new AbortController().signal,
      nowMs: () => 1_000,
      files: createNodeFileEndpointBackend({ nowMs: () => 1_000 }),
      identity: identity(),
      borrower: {
        borrow: async (input) => ({
          ok: true,
          result: input.direction === 'out' ? source : sink,
        }),
      },
    });
    expect(await copy.open()).toBeNull();
    const result = await copy.pump();
    expect(result.error).toBeNull();
    expect(reads).toBe(2);
    await copy.release(1_000_000);
  });

  it('starts a borrowed sink at its existing offset', async () => {
    const directory = await tempDir();
    const payload = Buffer.from('xy');
    const offsets: number[] = [];
    let sinkWritten = 5;
    const source: BorrowedFileSource = {
      kind: 'source',
      settleIo: async () => ({
        complete: true,
        certainty: 'proved',
        pending: [],
      }),
      stream: stream('out', 'ep.source'),
      path: path.join(directory, 'src.bin'),
      identity: { kind: 'posix', device: '1', inode: '2' },
      signal: new AbortController().signal,
      offset: () => 0,
      read: async () => ({ bytes: payload, eof: true }),
      release: async () => ({
        complete: true,
        certainty: 'proved',
        pending: [],
      }),
    };
    const sink: BorrowedFileSink = {
      kind: 'sink',
      stream: stream('in', 'ep.sink'),
      path: path.join(directory, 'sink.bin'),
      signal: new AbortController().signal,
      offset: () => 5,
      writtenOffset: () => sinkWritten,
      settleIo: async () => ({
        complete: true,
        certainty: 'proved',
        pending: [],
      }),
      write: async ({ offset, bytes }) => {
        offsets.push(offset);
        sinkWritten = offset + bytes.byteLength;
        return {
          kind: 'accepted',
          acceptedBytes: bytes.byteLength,
          writtenBytes: offset + bytes.byteLength,
          nextOffset: offset + bytes.byteLength,
          continued: false,
        };
      },
      release: async () => ({
        complete: true,
        certainty: 'proved',
        pending: [],
      }),
    };
    const copy = new CopyTransfer({
      operationId: 'op.test',
      requestId: 'r1.1000.abc',
      session: 'session',
      owner,
      cwd: directory,
      spec: {
        source: { stream: source.stream },
        sink: { stream: sink.stream },
      },
      limits: createDefaultLimits(),
      deadlineNativeMs: () => 1_000_000,
      signal: new AbortController().signal,
      nowMs: () => 1_000,
      files: createNodeFileEndpointBackend({ nowMs: () => 1_000 }),
      identity: identity(),
      borrower: {
        borrow: async (input) => ({
          ok: true,
          result: input.direction === 'out' ? source : sink,
        }),
      },
    });
    expect(await copy.open()).toBeNull();
    const result = await copy.pump();
    expect(result.error).toBeNull();
    expect(offsets).toEqual([5]);
    await copy.release(1_000_000);
  });

  it.each([true, false])(
    'requires written proof after a pipe queues bytes (settles=%s)',
    async (completes) => {
      const payload = Uint8Array.of(11, 22, 33);
      let accepted = 5;
      let written = 5;
      let finish!: () => void;
      const gate = new Promise<void>((resolve) => {
        finish = resolve;
      });
      const source: BorrowedFileSource = {
        kind: 'source',
        stream: { ...stream('out', 'ep.pipe-source'), kind: 'pipe' },
        path: null,
        identity: null,
        signal: new AbortController().signal,
        offset: () => 0,
        read: async () => ({ bytes: payload, eof: true }),
        settleIo: async () => ({
          complete: true,
          certainty: 'proved',
          pending: [],
        }),
        release: async () => ({
          complete: true,
          certainty: 'proved',
          pending: [],
        }),
      };
      const sink: BorrowedFileSink = {
        kind: 'sink',
        stream: { ...stream('in', 'ep.pipe-sink'), kind: 'pipe' },
        path: null,
        signal: new AbortController().signal,
        offset: () => accepted,
        writtenOffset: () => written,
        write: async ({ offset, bytes }) => {
          accepted = offset + bytes.length;
          return {
            kind: 'accepted',
            acceptedBytes: bytes.length,
            writtenBytes: written,
            nextOffset: accepted,
            continued: false,
          };
        },
        settleIo: async () => {
          await gate;
          if (completes) written = accepted;
          return {
            complete: completes,
            certainty: completes ? 'proved' : 'uncertain',
            pending: completes ? [] : ['write'],
          };
        },
        release: async () => ({
          complete: completes,
          certainty: completes ? 'proved' : 'uncertain',
          pending: completes ? [] : ['write'],
        }),
      };
      const copy = new CopyTransfer(
        input({
          spec: {
            source: { stream: source.stream },
            sink: { stream: sink.stream },
            hash: 'sha-256',
          },
          borrower: {
            borrow: async (request) => ({
              ok: true,
              result: request.direction === 'out' ? source : sink,
            }),
          },
        }),
      );
      expect(await copy.open()).toBeNull();
      const pumping = copy.pump();
      await new Promise((resolve) => setTimeout(resolve, 0));
      expect(accepted).toBe(8);
      expect(copy.bytes).toBe(0);
      expect(copy.result.digest).toBeNull();
      finish();
      const result = await pumping;
      expect(result.bytes).toBe(completes ? 3 : 0);
      expect(result.error?.code ?? null).toBe(
        completes ? null : 'DEADLINE_EXPIRED',
      );
      expect(result.digest !== null).toBe(completes);
      await copy.release(100_000);
    },
  );
});
