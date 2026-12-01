/**
 * @license
 * SPDX-License-Identifier: Apache-2.0
 */

/**
 * Lossless user-file tees.
 *
 * A tee is a user sink: it is never quota-charged, retained, released or
 * deleted. Writes are awaited, so a slow sink backpressures ingestion, and a
 * required tee failure is sticky and reported with its exact write prefix
 * instead of being converted into success.
 */

import { constants as fsConstants } from 'node:fs';
import { open as openFile } from 'node:fs/promises';
import type { FileHandle } from 'node:fs/promises';
import net from 'node:net';
import { setTimeout as sleep } from 'node:timers/promises';

import { pipeNameWithinBounds, validPipeTail } from '../pipe-name-grammar.js';
import type { OperationError, OutputSpec } from '../types.js';

/** `\\.\pipe\name` or `\\?\pipe\name`, with either slash. */
const WINDOWS_PIPE = /^[\\/]{2}[.?][\\/]pipe[\\/]/i;

/**
 * A path that looks like a pipe but fails the shared pipe-name grammar is
 * refused outright — never reinterpreted as a file to open. The tail rules
 * and the bounds are the ones every pipe route shares; the prefix spellings
 * this route accepts stay local to it.
 */
function validPipeName(path: string): boolean {
  const prefix = path.match(WINDOWS_PIPE);
  if (!prefix) return false;
  if (!pipeNameWithinBounds(path, prefix[0].length)) return false;
  return validPipeTail(path.slice(prefix[0].length));
}

/** The longest wait before a full FIFO is offered its bytes again. */
const FIFO_RETRY_MAX_MS = 50;

/*
 * A file-system write to a pipe nobody drains parks a libuv threadpool thread
 * until the reader returns. The pool is shared by every fs, dns and zlib call
 * in the process, so a few stalled sinks would freeze unrelated work, and a
 * FileHandle cannot close while that write is parked. So a Windows named pipe
 * is written as a socket, and a POSIX FIFO through a non-blocking descriptor
 * whose full buffer is retried on a timer (a libuv stream over a FIFO does not
 * resume after the reader drains on macOS).
 */
async function connectWindowsPipe(path: string): Promise<net.Socket> {
  const socket = net.connect({ path });
  // Write callbacks carry every failure; this only keeps an error event from
  // becoming an uncaught exception.
  socket.on('error', () => undefined);
  await new Promise<void>((resolve, reject) => {
    socket.once('error', reject);
    socket.once('connect', () => {
      socket.off('error', reject);
      resolve();
    });
  });
  return socket;
}

function writeStream(socket: net.Socket, bytes: Uint8Array): Promise<void> {
  return new Promise((resolve, reject) => {
    const closed = (): void =>
      reject(new Error('the tee destination closed during a write'));
    socket.once('close', closed);
    socket.write(bytes, (error) => {
      socket.off('close', closed);
      if (error) reject(error);
      else if (socket.destroyed) closed();
      else resolve();
    });
  });
}

function closeStream(socket: net.Socket, graceful: boolean): Promise<void> {
  if (socket.closed) return Promise.resolve();
  const closed = new Promise<void>((resolve) => {
    socket.once('close', () => resolve());
  });
  if (graceful) socket.end(() => socket.destroy());
  else socket.destroy();
  return closed;
}

export type TeeSpec = NonNullable<OutputSpec['tee']>[number];

export interface TeeWriteResult {
  readonly sink: number;
  readonly writtenPrefixEnd: number;
  readonly certainty: 'proved' | 'uncertain';
  readonly error: OperationError | null;
}

interface TeeState {
  readonly spec: TeeSpec;
  readonly required: boolean;
  handle: FileHandle | null;
  /** A Windows named pipe destination, written without the threadpool. */
  stream: net.Socket | null;
  /** A POSIX FIFO opened O_NONBLOCK: a full buffer is EAGAIN, retried. */
  nonBlocking: boolean;
  /** A FIFO, pipe, socket or device: no positioned writes (ESPIPE). */
  sequential: boolean;
  writtenPrefixEnd: number;
  error: OperationError | null;
  closed: boolean;
}

function sinkError(
  error: unknown,
  path: string,
  offset: number,
): OperationError {
  const code = (error as NodeJS.ErrnoException).code;
  const partialOutput = offset > 0 ? { retainedBytes: offset } : undefined;
  const base = {
    scope: path,
    partialOutput,
  };
  if (code === 'ENOSPC') {
    return {
      code: 'DISK_FULL',
      phase: 'write',
      message: 'the tee destination volume is full',
      retryable: false,
      ...base,
    };
  }
  if (code === 'EACCES' || code === 'EPERM') {
    return {
      code: 'FILE_PERMISSION',
      phase: 'write',
      message: 'the tee destination cannot be written by this process',
      retryable: false,
      ...base,
    };
  }
  return {
    code: 'ENDPOINT_BROKEN',
    phase: 'write',
    message:
      error instanceof Error ? error.message : 'the tee destination failed',
    retryable: false,
    certainty: 'uncertain',
    ...base,
  };
}

export class TeeSet {
  private readonly tees: TeeState[] = [];

  get requiredFailure(): OperationError | null {
    const failed = this.tees.find((tee) => tee.required && tee.error !== null);
    return failed?.error ?? null;
  }

  get paths(): string[] {
    return this.tees.map((tee) => tee.spec.path);
  }

  /**
   * Open one tee. A failure is recorded on that tee; previously opened handles
   * stay reachable so cleanup can close them.
   */
  async add(spec: TeeSpec): Promise<OperationError | null> {
    const state: TeeState = {
      spec,
      required: spec.lossy !== true,
      handle: null,
      stream: null,
      nonBlocking: false,
      sequential: false,
      writtenPrefixEnd: 0,
      error: null,
      closed: false,
    };
    this.tees.push(state);
    try {
      if (process.platform === 'win32' && WINDOWS_PIPE.test(spec.path)) {
        if (!validPipeName(spec.path)) {
          throw new Error(
            'the pipe name leaves the pipe namespace or has no tail',
          );
        }
        state.stream = await connectWindowsPipe(spec.path);
        state.sequential = true;
        return null;
      }
      state.handle = await openFile(
        spec.path,
        spec.overwrite === true ? 'w' : 'wx',
      );
      const stats = await state.handle.stat().catch(() => null);
      state.sequential = stats !== null && !stats.isFile();
      if (process.platform !== 'win32' && stats?.isFIFO() === true) {
        // The blocking open already waited for a reader, so the non-blocking
        // one cannot fail with ENXIO, and it holds the write side before the
        // blocking handle closes, so the reader never sees end of file.
        const blocking = state.handle;
        state.handle = await openFile(
          spec.path,
          fsConstants.O_WRONLY | fsConstants.O_NONBLOCK,
        );
        state.nonBlocking = true;
        await blocking.close();
      }
      return null;
    } catch (error) {
      const code = (error as NodeJS.ErrnoException).code;
      state.error =
        code === 'EEXIST'
          ? {
              code: 'FILE_EXISTS',
              phase: 'launch',
              message: 'tee destination exists and overwrite was not requested',
              retryable: false,
              scope: spec.path,
            }
          : code === 'ENOENT'
            ? {
                code: 'FILE_NOT_FOUND',
                phase: 'launch',
                message: 'tee destination directory does not exist',
                retryable: false,
                scope: spec.path,
              }
            : sinkError(error, spec.path, 0);
      return state.error;
    }
  }

  async write(bytes: Uint8Array, offset: number): Promise<TeeWriteResult[]> {
    const results: TeeWriteResult[] = [];
    for (let index = 0; index < this.tees.length; index += 1) {
      const tee = this.tees[index] as TeeState;
      if (tee.error !== null) {
        results.push({
          sink: index,
          writtenPrefixEnd: tee.writtenPrefixEnd,
          certainty: 'uncertain',
          error: tee.error,
        });
        continue;
      }
      if ((tee.handle === null && tee.stream === null) || tee.closed) {
        const error: OperationError = {
          code: 'ENDPOINT_CLOSED',
          phase: 'write',
          message: 'the tee destination is closed',
          retryable: false,
          scope: tee.spec.path,
        };
        results.push({
          sink: index,
          writtenPrefixEnd: tee.writtenPrefixEnd,
          certainty: 'proved',
          error,
        });
        continue;
      }
      if (tee.sequential && offset > tee.writtenPrefixEnd) {
        tee.error = {
          code: 'ENDPOINT_BROKEN',
          phase: 'write',
          message: 'a gap in the bytes for a sequential tee destination',
          retryable: false,
          certainty: 'proved',
          scope: tee.spec.path,
          partialOutput: { retainedBytes: tee.writtenPrefixEnd },
        };
        results.push({
          sink: index,
          writtenPrefixEnd: tee.writtenPrefixEnd,
          certainty: 'proved',
          error: tee.error,
        });
        continue;
      }
      try {
        if (tee.stream !== null) {
          const end = offset + bytes.byteLength;
          if (end > tee.writtenPrefixEnd) {
            await writeStream(
              tee.stream,
              bytes.subarray(tee.writtenPrefixEnd - offset),
            );
            tee.writtenPrefixEnd = end;
          }
          results.push({
            sink: index,
            writtenPrefixEnd: tee.writtenPrefixEnd,
            certainty: 'proved',
            error: null,
          });
          continue;
        }
        if (tee.handle === null) throw new Error('the tee handle is closed');
        if (tee.sequential) {
          // A stream destination cannot seek: append only the bytes past the
          // prefix it already holds, looping over partial writes.
          let next = tee.writtenPrefixEnd - offset;
          let retryMs = 1;
          while (next < bytes.byteLength) {
            let bytesWritten: number;
            try {
              ({ bytesWritten } = await tee.handle.write(
                bytes,
                next,
                bytes.byteLength - next,
                null,
              ));
            } catch (error) {
              if (
                !tee.nonBlocking ||
                (error as NodeJS.ErrnoException).code !== 'EAGAIN'
              )
                throw error;
              await sleep(retryMs);
              retryMs = Math.min(retryMs * 2, FIFO_RETRY_MAX_MS);
              continue;
            }
            if (bytesWritten === 0) {
              throw new Error('the tee destination accepted no bytes');
            }
            retryMs = 1;
            next += bytesWritten;
            tee.writtenPrefixEnd = offset + next;
          }
          results.push({
            sink: index,
            writtenPrefixEnd: tee.writtenPrefixEnd,
            certainty: 'proved',
            error: null,
          });
          continue;
        }
        const { bytesWritten } = await tee.handle.write(
          bytes,
          0,
          bytes.byteLength,
          offset,
        );
        if (bytesWritten === bytes.byteLength) {
          tee.writtenPrefixEnd = offset + bytesWritten;
          results.push({
            sink: index,
            writtenPrefixEnd: tee.writtenPrefixEnd,
            certainty: 'proved',
            error: null,
          });
          continue;
        }
        tee.writtenPrefixEnd = offset + bytesWritten;
        tee.error = {
          code: 'ENDPOINT_BROKEN',
          phase: 'write',
          message: 'the tee destination accepted a partial write',
          retryable: false,
          certainty: 'uncertain',
          scope: tee.spec.path,
          partialOutput: { retainedBytes: tee.writtenPrefixEnd },
        };
        results.push({
          sink: index,
          writtenPrefixEnd: tee.writtenPrefixEnd,
          certainty: 'uncertain',
          error: tee.error,
        });
      } catch (error) {
        tee.error = sinkError(error, tee.spec.path, offset);
        results.push({
          sink: index,
          writtenPrefixEnd: tee.writtenPrefixEnd,
          certainty: 'uncertain',
          error: tee.error,
        });
      }
    }
    return results;
  }

  /** Flush then close every opened handle; a failure is sticky per tee. */
  async finalize(): Promise<void> {
    for (const tee of this.tees) {
      if (tee.closed) {
        continue;
      }
      if (tee.stream !== null) {
        // Every write was awaited into the pipe; ending waits for a Windows
        // reader to drain it, as a flush of the pipe did.
        await closeStream(tee.stream, true);
        tee.stream = null;
      }
      if (tee.handle === null) {
        tee.closed = true;
        continue;
      }
      try {
        // Only a regular file holds bytes to flush. A FIFO or character
        // device has nothing durable, and Linux refuses fsync on both.
        if (!tee.sequential) await tee.handle.sync();
      } catch (error) {
        tee.error = sinkError(error, tee.spec.path, tee.writtenPrefixEnd);
      }
      try {
        await tee.handle.close();
        tee.closed = true;
      } catch (error: unknown) {
        tee.error = sinkError(error, tee.spec.path, tee.writtenPrefixEnd);
      }
    }
  }

  /** Close without flushing; used when opening was revoked or the store closes. */
  async closeQuietly(): Promise<void> {
    for (const tee of this.tees) {
      if (tee.closed) {
        continue;
      }
      if (tee.stream !== null) {
        // Destroying abandons a write the reader never drained.
        await closeStream(tee.stream, false);
        tee.stream = null;
      }
      if (tee.handle !== null) {
        await tee.handle.close();
      }
      tee.closed = true;
    }
  }

  get hasOpenHandles(): boolean {
    return this.tees.some(
      (tee) => (tee.handle !== null || tee.stream !== null) && !tee.closed,
    );
  }
}
