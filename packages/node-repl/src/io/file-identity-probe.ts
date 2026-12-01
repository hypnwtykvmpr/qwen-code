/**
 * @license
 * SPDX-License-Identifier: Apache-2.0
 */
import { constants as fsConstants } from 'node:fs';
import fs from 'node:fs/promises';
import os from 'node:os';
import path from 'node:path';

export interface FileIdentity {
  dev: number;
  ino: number;
}

export interface FileIdentityProbeIo {
  /** Identity reported by an open handle (fstat). */
  handleIdentity(file: string): Promise<FileIdentity>;
  /** Identity reported for the path itself (lstat). */
  pathIdentity(file: string): Promise<FileIdentity>;
}

const nodeIo: FileIdentityProbeIo = {
  async handleIdentity(file) {
    const handle = await fs.open(file, fsConstants.O_RDONLY);
    try {
      const { dev, ino } = await handle.stat();
      return { dev, ino };
    } finally {
      await handle.close();
    }
  },
  async pathIdentity(file) {
    const { dev, ino } = await fs.lstat(file);
    return { dev, ino };
  },
};

export class FileIdentityProbeError extends Error {
  constructor(
    readonly handle: FileIdentity,
    readonly path: FileIdentity,
    readonly nodeVersion: string,
  ) {
    super(
      `Node.js ${nodeVersion} reports a different identity for an open file ` +
        `(dev ${handle.dev}, ino ${handle.ino}) than for its path ` +
        `(dev ${path.dev}, ino ${path.ino}). The shell proves its control ` +
        'records by that identity and cannot start on this runtime. ' +
        'Run it with Node.js 26 or newer.',
    );
    this.name = 'FileIdentityProbeError';
  }
}

/**
 * Proves that the running Node.js reports one identity for a file whether it
 * is read through an open handle or through its path. Node.js 22.15 on Windows
 * reports dev 0 for every path lstat while fstat reports the volume serial, so
 * every published-record proof fails much later with an opaque error.
 */
export async function assertExistingFileIdentity(options: {
  file: string;
  io?: FileIdentityProbeIo;
  nodeVersion?: string;
}): Promise<void> {
  const io = options.io ?? nodeIo;
  const handle = await io.handleIdentity(options.file);
  const byPath = await io.pathIdentity(options.file);
  if (handle.dev !== byPath.dev || handle.ino !== byPath.ino)
    throw new FileIdentityProbeError(
      handle,
      byPath,
      options.nodeVersion ?? process.version,
    );
}

export async function assertConsistentFileIdentity(
  options: {
    directory?: string;
    io?: FileIdentityProbeIo;
    nodeVersion?: string;
  } = {},
): Promise<void> {
  const root = await fs.mkdtemp(
    path.join(options.directory ?? os.tmpdir(), 'node-repl-io-identity-'),
  );
  try {
    const file = path.join(root, 'probe');
    await fs.writeFile(file, '', { flag: 'wx', mode: 0o600 });
    await assertExistingFileIdentity({
      file,
      io: options.io,
      ...(options.nodeVersion === undefined
        ? {}
        : { nodeVersion: options.nodeVersion }),
    });
  } finally {
    await fs.rm(root, { recursive: true, force: true });
  }
}
