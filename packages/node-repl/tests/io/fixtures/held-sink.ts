/**
 * @license
 * Copyright 2026 Qwen Team
 * SPDX-License-Identifier: Apache-2.0
 */

/**
 * A tee sink that accepts bytes but makes the writer block until it is
 * released: a Windows named pipe, or a real FIFO on macOS and Linux.
 *
 * The acceptance contract's slow-consumer clauses need a sink whose write
 * blocks. On Windows a named pipe gives that for free; on Unix only a FIFO
 * does. The reader is opened non-blocking and pumps only after `release()`, so
 * the writer fills the kernel buffer and then waits, exactly as a real slow
 * consumer would.
 */

import { execFileSync } from 'node:child_process';
import { randomUUID } from 'node:crypto';
import fs from 'node:fs';
import net from 'node:net';
import os from 'node:os';
import path from 'node:path';

export interface HeldSink {
  /** The path passed to `output.tee[].path`. */
  readonly path: string;
  /** Every byte the sink has drained, in order. */
  received(): Buffer;
  /**
   * True once the tee has delivered bytes. On Unix nothing can be observed
   * before the reader drains, so this is only meaningful on Windows.
   */
  connected(): boolean;
  /** Start draining: the blocked writer resumes. */
  release(): void;
  /** Settles when the writer closes its side. */
  readonly ended: Promise<void>;
  /** Stop draining, close the read side and remove the scratch path. */
  close(): void;
}

/**
 * Bytes a blocked-tee case asks its child to write. A paused Windows named pipe
 * still absorbs 80 KiB (measured: the write resolves in 4 ms) and holds at
 * 160 KiB, so Windows needs the larger payload; a darwin FIFO blocks at ~16 KiB
 * and the child only exits inside ~96 KiB, so those hosts keep 80 KiB.
 */
export function heldTeePayloadBytes(): number {
  return process.platform === 'win32' ? 160 * 1024 : 80 * 1024;
}

/** Registry for the named-pipe servers a caller wants closed in `afterEach`. */
export type ServerRegistry = net.Server[];

export async function heldSink(
  servers: ServerRegistry = [],
): Promise<HeldSink> {
  if (process.platform === 'win32') {
    const name = `\\\\.\\pipe\\io-held-${randomUUID()}`;
    const chunks: Buffer[] = [];
    let socket: net.Socket | null = null;
    let resolveEnded: () => void = () => undefined;
    const ended = new Promise<void>((resolve) => {
      resolveEnded = resolve;
    });
    const server = net.createServer((accepted) => {
      accepted.pause();
      socket = accepted;
      accepted.on('data', (chunk: Buffer) => chunks.push(chunk));
      accepted.on('end', resolveEnded);
      accepted.on('close', resolveEnded);
      accepted.on('error', resolveEnded);
    });
    await new Promise<void>((resolve) => server.listen(name, resolve));
    servers.push(server);
    let done = false;
    return {
      path: name,
      received: () => Buffer.concat(chunks),
      connected: () => socket !== null,
      release: () => socket?.resume(),
      ended,
      close: () => {
        if (done) return;
        done = true;
        if (servers.includes(server))
          servers.splice(servers.indexOf(server), 1);
        socket?.destroy();
        server.close();
      },
    };
  }

  const directory = fs.mkdtempSync(path.join(os.tmpdir(), 'io-held-'));
  const fifo = path.join(directory, 'sink.fifo');
  execFileSync('mkfifo', [fifo]);
  const chunks: Buffer[] = [];
  let connected = false;
  let releasing = false;
  let closed = false;
  let resolveEnded: () => void = () => undefined;
  const ended = new Promise<void>((resolve) => {
    resolveEnded = resolve;
  });
  // O_NONBLOCK so the open does not wait for a writer, and so a read of an
  // empty FIFO returns EAGAIN instead of blocking the event loop.
  const fd = fs.openSync(fifo, fs.constants.O_RDONLY | fs.constants.O_NONBLOCK);
  const buffer = Buffer.alloc(65_536);
  const pump = (): void => {
    if (closed) return;
    try {
      for (;;) {
        const read = fs.readSync(fd, buffer, 0, buffer.length, null);
        if (read === 0) {
          resolveEnded();
          return;
        }
        connected = true;
        chunks.push(Buffer.from(buffer.subarray(0, read)));
      }
    } catch (error) {
      const code = (error as NodeJS.ErrnoException).code;
      if (code === 'EAGAIN' || code === 'EWOULDBLOCK') return;
      resolveEnded();
    }
  };
  const timer = setInterval(() => {
    if (releasing) pump();
  }, 20);
  timer.unref?.();
  return {
    path: fifo,
    received: () => Buffer.concat(chunks),
    connected: () => connected,
    release: () => {
      releasing = true;
      pump();
    },
    ended,
    close: () => {
      if (closed) return;
      closed = true;
      clearInterval(timer);
      try {
        fs.closeSync(fd);
      } catch {
        // The writer already closed its side.
      }
      fs.rmSync(directory, { recursive: true, force: true });
    },
  };
}
