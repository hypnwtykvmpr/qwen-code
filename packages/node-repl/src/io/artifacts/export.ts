/**
 * @license
 * SPDX-License-Identifier: Apache-2.0
 */

/**
 * Copy managed artifact bytes into a caller-chosen user sink.
 *
 * The destination is opened without truncation first and compared to the source
 * by handle identity, so a hardlink or symlink alias cannot make the export
 * erase the artifact it is reading. Only an unrelated destination is truncated.
 * Writes advance by the bytes actually accepted, and a close or sync failure is
 * never reported as success.
 */

import { createHash } from 'node:crypto';
import { open } from 'node:fs/promises';
import type { FileHandle } from 'node:fs/promises';

import type { OperationError } from '../types.js';

export interface ExportRequest {
  readonly source: string;
  readonly destination: string;
  readonly overwrite: boolean;
  readonly digestRequested: boolean;
  readonly expectedDigest: { algorithm: 'sha-256'; hex: string } | null;
  /** Transfer a failed close to the caller, keeping its deletion pin and owner. */
  readonly retainClose: (retry: () => Promise<void>) => void;
  /** Development fault probe: runs after each accepted partial write. */
  readonly afterPartialWrite?: (index: number) => void | Promise<void>;
  /** Development fault probe: bound one destination write request. */
  readonly writeChunkLimit?: number;
}

export type ExportOutcome =
  | {
      ok: true;
      bytes: number;
      digest: { algorithm: 'sha-256'; hex: string } | null;
    }
  | { ok: false; error: OperationError };

function fsError(error: unknown, destination: string): OperationError {
  const code = (error as NodeJS.ErrnoException).code;
  const common = {
    phase: 'artifact' as const,
    retryable: false,
    nextStep: 'Choose another destination or allow overwrite explicitly.',
  };
  if (code === 'EEXIST') {
    return {
      code: 'FILE_EXISTS',
      message: 'destination already exists and overwrite was not requested',
      ...common,
    };
  }
  if (code === 'ENOENT') {
    return {
      code: 'FILE_NOT_FOUND',
      message: `destination directory does not exist: ${destination}`,
      ...common,
    };
  }
  if (code === 'ENOSPC') {
    return {
      code: 'DISK_FULL',
      message: 'the destination volume has no space for the export',
      ...common,
    };
  }
  if (code === 'EACCES' || code === 'EPERM') {
    return {
      code: 'FILE_PERMISSION',
      message: 'the destination cannot be written by this process',
      ...common,
    };
  }
  return {
    code: 'INTERNAL',
    phase: 'artifact',
    message: error instanceof Error ? error.message : 'export failed',
    retryable: false,
    certainty: 'uncertain',
  };
}

async function openDestination(
  request: ExportRequest,
): Promise<
  { handle: FileHandle; created: boolean } | { error: OperationError }
> {
  if (!request.overwrite) {
    try {
      return { handle: await open(request.destination, 'wx'), created: true };
    } catch (error) {
      return { error: fsError(error, request.destination) };
    }
  }
  try {
    // Never truncate here: identity is checked first.
    return { handle: await open(request.destination, 'r+'), created: false };
  } catch (error) {
    if ((error as NodeJS.ErrnoException).code !== 'ENOENT') {
      return { error: fsError(error, request.destination) };
    }
  }
  try {
    return { handle: await open(request.destination, 'wx'), created: true };
  } catch (error) {
    return { error: fsError(error, request.destination) };
  }
}

export async function exportManaged(
  request: ExportRequest,
): Promise<ExportOutcome> {
  let source: FileHandle;
  try {
    source = await open(request.source, 'r');
  } catch (error) {
    return { ok: false, error: fsError(error, request.destination) };
  }

  let heldSource: FileHandle | null = source;
  let heldDestination: FileHandle | null = null;
  let retained = false;
  const closeBoth = async (): Promise<unknown> => {
    let failure: unknown = null;
    if (heldDestination !== null) {
      try {
        await heldDestination.close();
        heldDestination = null;
      } catch (error) {
        failure = error;
      }
    }
    if (heldSource !== null) {
      try {
        await heldSource.close();
        heldSource = null;
      } catch (error) {
        failure ??= error;
      }
    }
    if (failure !== null && !retained) {
      retained = true;
      request.retainClose(async () => {
        const error = await closeBoth();
        if (error !== null) throw error;
      });
    }
    return failure;
  };

  let sourceIdentity: { dev: number; ino: number };
  try {
    const info = await source.stat();
    sourceIdentity = { dev: info.dev, ino: info.ino };
  } catch (error) {
    await closeBoth();
    return { ok: false, error: fsError(error, request.destination) };
  }

  const opened = await openDestination(request);
  if ('error' in opened) {
    await closeBoth();
    return { ok: false, error: opened.error };
  }
  const destination = opened.handle;
  heldDestination = destination;

  const fail = async (
    error: OperationError,
    written: number,
  ): Promise<ExportOutcome> => {
    await closeBoth();
    return {
      ok: false,
      error:
        written > 0
          ? { ...error, partialOutput: { retainedBytes: written } }
          : error,
    };
  };

  try {
    if (opened.created) {
      // A file this call created cannot alias the source.
      await destination.truncate(0);
    } else {
      const target = await destination.stat();
      const comparable =
        target.ino !== 0 &&
        sourceIdentity.ino !== 0 &&
        typeof target.dev === 'number' &&
        typeof sourceIdentity.dev === 'number';
      if (!comparable) {
        return await fail(
          {
            code: 'INTERNAL',
            phase: 'artifact',
            message:
              'the overwrite destination identity cannot be verified; refusing to truncate it',
            retryable: false,
            certainty: 'uncertain',
          },
          0,
        );
      }
      if (
        target.dev === sourceIdentity.dev &&
        target.ino === sourceIdentity.ino
      ) {
        return await fail(
          {
            code: 'ARGUMENT_INVALID',
            phase: 'artifact',
            message:
              'the destination is the artifact itself or an alias of it; refusing to truncate the source',
            retryable: false,
          },
          0,
        );
      }
      await destination.truncate(0);
    }
  } catch (error) {
    return await fail(fsError(error, request.destination), 0);
  }

  const hash = createHash('sha-256');
  // Authoritative accepted prefix: advanced after every partial write, never
  // only after a whole source chunk.
  let written = 0;
  let writeIndex = 0;
  try {
    const buffer = Buffer.allocUnsafe(65_536);
    for (;;) {
      const { bytesRead } = await source.read(
        buffer,
        0,
        buffer.length,
        written,
      );
      if (bytesRead === 0) {
        break;
      }
      const chunk = buffer.subarray(0, bytesRead);
      hash.update(chunk);
      let offset = 0;
      const limit =
        request.writeChunkLimit !== undefined &&
        Number.isSafeInteger(request.writeChunkLimit) &&
        request.writeChunkLimit > 0
          ? request.writeChunkLimit
          : bytesRead;
      while (offset < bytesRead) {
        const take = Math.min(limit, bytesRead - offset);
        // written already equals this chunk's start plus the bytes accepted in
        // this loop, so it is the exact destination position. Adding offset
        // again would leave holes between written ranges.
        const outcome = await destination.write(chunk, offset, take, written);
        if (outcome.bytesWritten <= 0) {
          throw new Error('the destination accepted no bytes');
        }
        offset += outcome.bytesWritten;
        written += outcome.bytesWritten;
        await request.afterPartialWrite?.(writeIndex);
        writeIndex += 1;
      }
    }
    await destination.sync();
  } catch (error) {
    return await fail(fsError(error, request.destination), written);
  }

  const closeFailure = await closeBoth();
  if (closeFailure !== null) {
    return {
      ok: false,
      error: {
        ...fsError(closeFailure, request.destination),
        partialOutput: { retainedBytes: written },
      },
    };
  }

  const hex = hash.digest('hex');
  if (request.expectedDigest !== null && request.expectedDigest.hex !== hex) {
    return {
      ok: false,
      error: {
        code: 'INTERNAL',
        phase: 'artifact',
        message:
          'exported bytes do not match the recorded artifact digest; the export is not a verified copy',
        retryable: false,
        certainty: 'uncertain',
        partialOutput: { retainedBytes: written },
      },
    };
  }
  return {
    ok: true,
    bytes: written,
    digest: request.digestRequested ? { algorithm: 'sha-256', hex } : null,
  };
}
