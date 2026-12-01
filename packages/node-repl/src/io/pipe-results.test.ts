import { describe, expect, it } from 'vitest';

import { closePipeListener, projectPipeClose } from './pipe-results.js';
import type { EndpointDescriptor } from './types.js';
import type { PipeCloseObservation } from './pipe-contract.js';

const owner = {
  hostId: 'h',
  brokerInstance: 'b',
  sessionId: 's',
  generation: 1,
};
const stream = (direction: 'out' | 'in', number = 9) => ({
  owner,
  workerIncarnation: 'w1',
  operationId: null,
  endpointId: 'ep.1',
  streamNumber: number,
  kind: 'pipe' as const,
  direction,
  media: 'bytes' as const,
  halfClose: 'unsupported' as const,
  finalOffset: null,
});

function descriptor(
  streams = [stream('out'), stream('in')],
): EndpointDescriptor {
  return {
    endpointId: 'ep.1',
    requestId: 'r1.1700000000000.aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa',
    owner,
    workerIncarnation: 'w1',
    state: 'closed',
    kind: 'pipe-connection',
    listenerId: 'ls.1',
    endpoint: null,
    streams,
    consumerMode: 'live',
    retainedRange: null,
    capture: null,
    createdAt: '2026-01-01T00:00:00.000Z',
    deadlineAt: null,
    counters: {
      accepted: 0,
      written: 0,
      peerRead: null,
      retained: 0,
      discarded: 0,
    },
    error: null,
  };
}

const observed = (
  overrides: Partial<PipeCloseObservation> = {},
): PipeCloseObservation => ({
  scope: 'job',
  complete: true,
  certainty: 'proved',
  pending: [],
  closedDirections: ['out', 'in'],
  disposition: 'discarded',
  discarded: [
    { direction: 'out', start: 0, end: 3 },
    { direction: 'in', start: 2, end: 5 },
  ],
  ...overrides,
});

describe('projectPipeClose', () => {
  it('keeps one exact page per direction on the shared number', () => {
    const result = projectPipeClose(descriptor(), observed());
    expect(result.closed).toBe(true);
    expect(result.discarded.map((page) => page.direction).sort()).toEqual([
      'in',
      'out',
    ]);
    expect(new Set(result.discarded.map((page) => page.streamNumber))).toEqual(
      new Set([9]),
    );
  });

  it('reflects the requested direction and keeps the opposite direction open', () => {
    const directional = projectPipeClose(
      descriptor(),
      observed({
        closedDirections: ['out'],
        discarded: [{ direction: 'out', start: 0, end: 1 }],
      }),
      'out',
    );
    expect(directional.closed).toBe(true);
    expect(directional.closedDirections).toEqual(['out']);
    const both = projectPipeClose(
      descriptor(),
      observed({ closedDirections: ['out'], discarded: [] }),
    );
    expect(both.closed).toBe(false);
  });

  it('rejects invalid ranges and noncanonical identity', () => {
    expect(() =>
      projectPipeClose(
        descriptor(),
        observed({ discarded: [{ direction: 'out', start: 4, end: 2 }] }),
      ),
    ).toThrow();
    expect(() =>
      projectPipeClose(
        descriptor([stream('out', 9), stream('in', 10)]),
        observed({ discarded: [] }),
      ),
    ).toThrow();
  });

  it('matches pending tags exactly, not by substring', async () => {
    const pipes = {
      closeListener: async () => ({
        ok: true,
        result: {
          closed: false,
          pending: ['connection:ep.1', 'connection:ep.10', 'open:ep.opening'],
        },
      }),
      list: () => [
        { ...descriptor(), endpointId: 'ep.1', listenerId: 'ls.1' },
        { ...descriptor(), endpointId: 'ep.10', listenerId: 'ls.1' },
        { ...descriptor(), endpointId: 'ep.other', listenerId: 'ls.2' },
      ],
    };
    const result = await closePipeListener(pipes as never, {
      session: 's',
      listenerId: 'ls.1',
    });
    expect(result.ok).toBe(true);
    if (!result.ok) return;
    expect(result.result.pending).toEqual([9]);
    expect(result.result.pendingCleanup).toEqual([
      'connection:ep.1',
      'connection:ep.10',
      'open:ep.opening',
    ]);
  });
});
