import { mkdtemp, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';

import { afterEach, describe, expect, it } from 'vitest';

import type { GapRecord, StreamRef } from '../types.js';
import {
  GAP_SIDECAR_SCHEMA_VERSION,
  encodeGapSidecar,
  readGapSidecar,
} from './gaps.js';

const directories: string[] = [];

afterEach(async () => {
  for (const directory of directories.splice(0)) {
    await rm(directory, { recursive: true, force: true }).catch(
      () => undefined,
    );
  }
});

async function directory(): Promise<string> {
  const path = await mkdtemp(join(tmpdir(), 'node-repl-gaps-'));
  directories.push(path);
  return path;
}

const stream: StreamRef = {
  owner: {
    hostId: 'host',
    brokerInstance: 'broker',
    sessionId: 'session',
    generation: 1,
  },
  workerIncarnation: null,
  operationId: 'op',
  endpointId: null,
  streamNumber: 7,
  kind: 'process-stdout',
  direction: 'out',
  media: 'bytes',
  halfClose: 'unsupported',
  finalOffset: null,
};

const causes: Array<GapRecord['cause']> = [
  'lossy-preview',
  'cancel-discard',
  'stream-reset',
];

describe('gap sidecar', () => {
  it('round-trips every canonical cause with exact ranges', async () => {
    const path = join(await directory(), 'gaps.json');
    const ranges: GapRecord[] = causes.map((cause, index) => ({
      streamNumber: 7,
      direction: 'out',
      start: index * 10,
      end: index * 10 + 5,
      cause,
    }));
    await writeFile(path, encodeGapSidecar('a'.repeat(32), ranges));
    const read = await readGapSidecar(path, stream);
    expect(read?.ranges).toEqual(ranges);
    expect(read?.bytes).toBeGreaterThan(0);
  });

  it('refuses an unknown schema version without inventing ranges', async () => {
    const path = join(await directory(), 'gaps.json');
    await writeFile(
      path,
      JSON.stringify({
        schemaVersion: 2,
        artifactId: 'a',
        ranges: [[0, 1, 0]],
      }),
    );
    expect(await readGapSidecar(path, stream)).toBeNull();
  });

  it('refuses malformed, reversed and out-of-set ranges', async () => {
    const base = await directory();
    const cases: unknown[] = [
      { schemaVersion: GAP_SIDECAR_SCHEMA_VERSION, ranges: [[2, 1, 0]] },
      { schemaVersion: GAP_SIDECAR_SCHEMA_VERSION, ranges: [[0, 1, 9]] },
      { schemaVersion: GAP_SIDECAR_SCHEMA_VERSION, ranges: [[0, 1]] },
      { schemaVersion: GAP_SIDECAR_SCHEMA_VERSION, ranges: 'nope' },
      { schemaVersion: GAP_SIDECAR_SCHEMA_VERSION, ranges: [[-1, 1, 0]] },
    ];
    let index = 0;
    for (const value of cases) {
      const path = join(base, `case-${index}.json`);
      index += 1;
      await writeFile(path, JSON.stringify(value));
      expect(await readGapSidecar(path, stream)).toBeNull();
    }
  });

  it('refuses a sidecar larger than the caller bound', async () => {
    const path = join(await directory(), 'gaps.json');
    await writeFile(
      path,
      encodeGapSidecar('a'.repeat(32), [
        {
          streamNumber: 7,
          direction: 'out',
          start: 0,
          end: 1,
          cause: 'stream-reset',
        },
      ]),
    );
    expect(await readGapSidecar(path, stream, 4)).toBeNull();
  });

  it('reports a missing sidecar as absent rather than empty evidence', async () => {
    expect(
      await readGapSidecar(join(await directory(), 'absent.json'), stream),
    ).toBeNull();
  });
});
