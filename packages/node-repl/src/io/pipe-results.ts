import type {
  EndpointDescriptor,
  GapPage,
  GapRecord,
  PipeConnectionCloseResult,
  PipeListenerCloseResult,
  StreamDirection,
  ToolResult,
} from './types.js';
import type { PipeCloseObservation } from './pipe-contract.js';
import type { PipeEndpointRegistry } from './pipe-registry.js';
import { success } from './response.js';

function validRange(range: PipeCloseObservation['discarded'][number]): void {
  if (
    (range.direction !== 'out' && range.direction !== 'in') ||
    !Number.isSafeInteger(range.start) ||
    !Number.isSafeInteger(range.end) ||
    range.start < 0 ||
    range.end < range.start
  ) {
    throw new Error('close observation contains an invalid discarded range');
  }
}

export function projectPipeClose(
  endpoint: EndpointDescriptor,
  observed: PipeCloseObservation,
  requestedDirection?: StreamDirection,
): PipeConnectionCloseResult {
  const numbers = new Set<number>();
  const directions = new Set<StreamDirection>();
  for (const stream of endpoint.streams) {
    if (
      !Number.isSafeInteger(stream.streamNumber) ||
      stream.streamNumber <= 0 ||
      (stream.direction !== 'out' && stream.direction !== 'in') ||
      directions.has(stream.direction)
    ) {
      throw new Error('endpoint stream identity is not canonical');
    }
    directions.add(stream.direction);
    numbers.add(stream.streamNumber);
  }
  if (numbers.size > 1)
    throw new Error('a duplex endpoint must share one stream number');
  const requested: StreamDirection[] =
    requestedDirection === undefined ? ['out', 'in'] : [requestedDirection];
  const byDirection = new Map<StreamDirection, GapRecord[]>();
  for (const range of observed.discarded) {
    validRange(range);
    const stream = endpoint.streams.find(
      (value) => value.direction === range.direction,
    );
    if (stream === undefined) {
      throw new Error(
        'close observation names discarded bytes for a direction with no stream identity',
      );
    }
    const list = byDirection.get(range.direction) ?? [];
    list.push({
      streamNumber: stream.streamNumber,
      direction: range.direction,
      start: range.start,
      end: range.end,
      cause: 'cancel-discard',
    });
    byDirection.set(range.direction, list);
  }
  const pages: GapPage[] = [];
  for (const [direction, ranges] of byDirection) {
    const stream = endpoint.streams.find(
      (value) => value.direction === direction,
    );
    if (stream === undefined) continue;
    pages.push({
      streamNumber: stream.streamNumber,
      direction,
      ranges,
      nextCursor: null,
      truncated: false,
      retainedRanges: ranges.length,
    });
  }
  const closedDirections = observed.closedDirections.filter((direction) =>
    requested.includes(direction),
  );
  return {
    closed:
      observed.complete &&
      observed.certainty === 'proved' &&
      observed.pending.length === 0 &&
      requested.every((direction) => closedDirections.includes(direction)),
    closedDirections: [...closedDirections],
    disposition: observed.disposition,
    discarded: pages,
    pendingCleanup: [...observed.pending],
  };
}

function identityMatches(
  item: string,
  endpointId: string,
  streamNumber: number,
): boolean {
  if (item === endpointId || item === String(streamNumber)) return true;
  return item.slice(item.lastIndexOf(':') + 1) === endpointId;
}

export async function closePipeListener(
  pipes: PipeEndpointRegistry,
  input: Parameters<PipeEndpointRegistry['closeListener']>[0],
  descriptor?: EndpointDescriptor,
): Promise<ToolResult<PipeListenerCloseResult>> {
  const closed = await pipes.closeListener(input);
  if (!closed.ok) return closed;
  const inventory = pipes
    .list(input.session)
    .filter(
      (candidate) =>
        candidate.kind === 'pipe-connection' &&
        candidate.listenerId === input.listenerId &&
        (descriptor === undefined ||
          candidate.owner.sessionId === descriptor.owner.sessionId),
    );
  const numbered = inventory.flatMap((candidate) =>
    candidate.streams.slice(0, 1).map((stream) => ({
      endpointId: candidate.endpointId,
      number: stream.streamNumber,
    })),
  );
  const pending: number[] = [];
  for (const item of closed.result.pending) {
    for (const entry of numbered) {
      if (
        !pending.includes(entry.number) &&
        identityMatches(item, entry.endpointId, entry.number)
      ) {
        pending.push(entry.number);
      }
    }
  }
  return success({
    closed: closed.result.closed,
    pending,
    pendingCleanup: [...closed.result.pending],
  });
}
