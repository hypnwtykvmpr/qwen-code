/**
 * @license
 * SPDX-License-Identifier: Apache-2.0
 */

/**
 * Internal versioned gap-evidence sidecar.
 *
 * The public artifact manifest is not extended. Gap ranges are persisted next to
 * the data so a forced-close or stream-reset loss survives restart, bounded by the
 * configured gap disk caps. Parsing never invents a range and refuses an unknown
 * schema version.
 */

import { readFile, stat, writeFile } from 'node:fs/promises';

import type { GapRecord, StreamRef } from '../types.js';

export const GAP_SIDECAR_SCHEMA_VERSION = 1;
export const GAP_SIDECAR_MAX_BYTES = 4_194_304;

const CAUSES: ReadonlyArray<GapRecord['cause']> = [
  'lossy-preview',
  'cancel-discard',
  'stream-reset',
];

interface EncodedGapSidecar {
  schemaVersion: 1;
  artifactId: string;
  ranges: Array<[number, number, number]>;
}

export function encodeGapSidecar(
  artifactId: string,
  ranges: readonly GapRecord[],
): Buffer {
  const encoded: EncodedGapSidecar = {
    schemaVersion: GAP_SIDECAR_SCHEMA_VERSION,
    artifactId,
    ranges: ranges.map((range) => [
      range.start,
      range.end,
      Math.max(0, CAUSES.indexOf(range.cause)),
    ]),
  };
  return Buffer.from(JSON.stringify(encoded), 'utf8');
}

export interface GapSidecarRead {
  readonly ranges: GapRecord[];
  readonly bytes: number;
}

function isExactNonNegative(value: unknown): value is number {
  return typeof value === 'number' && Number.isSafeInteger(value) && value >= 0;
}

export async function readGapSidecar(
  path: string,
  stream: StreamRef,
  maxBytes = GAP_SIDECAR_MAX_BYTES,
  onFailure?: (error: unknown) => void,
): Promise<GapSidecarRead | null> {
  const failed = (error: unknown): null => {
    if ((error as NodeJS.ErrnoException | null)?.code !== 'ENOENT') {
      try {
        onFailure?.(error);
      } catch {
        /* Observation cannot change optional coverage. */
      }
    }
    return null;
  };
  const malformed = () => failed(new Error('Malformed gap sidecar.'));
  let info;
  try {
    info = await stat(path);
  } catch (error) {
    return failed(error);
  }
  if (!info.isFile() || info.size > maxBytes) {
    return malformed();
  }
  let parsed: unknown;
  try {
    parsed = JSON.parse(await readFile(path, 'utf8'));
  } catch (error) {
    return failed(error);
  }
  if (typeof parsed !== 'object' || parsed === null) {
    return malformed();
  }
  const candidate = parsed as Partial<EncodedGapSidecar>;
  if (candidate.schemaVersion !== GAP_SIDECAR_SCHEMA_VERSION) {
    return Number.isSafeInteger(candidate.schemaVersion) &&
      candidate.schemaVersion! > 0
      ? null
      : malformed();
  }
  if (!Array.isArray(candidate.ranges)) {
    return malformed();
  }
  const ranges: GapRecord[] = [];
  for (const entry of candidate.ranges) {
    if (
      !Array.isArray(entry) ||
      entry.length !== 3 ||
      !isExactNonNegative(entry[0]) ||
      !isExactNonNegative(entry[1]) ||
      !isExactNonNegative(entry[2]) ||
      entry[1] <= entry[0]
    ) {
      return malformed();
    }
    const cause = CAUSES[entry[2] as number];
    if (cause === undefined) {
      return malformed();
    }
    ranges.push({
      streamNumber: stream.streamNumber,
      direction: stream.direction,
      start: entry[0],
      end: entry[1],
      cause,
    });
  }
  return { ranges, bytes: info.size };
}

export async function writeGapSidecar(
  path: string,
  artifactId: string,
  ranges: readonly GapRecord[],
): Promise<number> {
  const body = encodeGapSidecar(artifactId, ranges);
  await writeFile(path, body, { flag: 'w' });
  return body.byteLength;
}
