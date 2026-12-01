import { describe, expect, it } from 'vitest';

import { createDefaultLimits } from './limits.js';
import type { OperationError } from './types.js';
import { WRITE_RECORD_BYTES, WriteLedger } from './writes.js';

function ledgerWith(
  overrides: {
    retainedPerDirection?: number;
    bytesPerDirection?: number;
    writeIdMaxBytes?: number;
  } = {},
): WriteLedger {
  const base = createDefaultLimits();
  return new WriteLedger({
    ...base,
    writes: { ...base.writes, ...overrides },
  });
}

const bytes = (text: string): Uint8Array => new Uint8Array(Buffer.from(text));

function ack(acceptedBytes: number, nextOffset: number, written = nextOffset) {
  return { acceptedBytes, nextOffset, writtenBytes: written, peerRead: null };
}

describe('write ledger', () => {
  it('reports late proved bytes after uncertainty without allowing replay', () => {
    const ledger = ledgerWith();
    const request = { writeId: 'late', offset: 0, bytes: bytes('abcd') };
    ledger.begin(request);
    ledger.reject('late', {
      acceptedBytes: 0,
      writtenBytes: 0,
      certainty: 'uncertain',
      error: {
        code: 'DEADLINE_EXPIRED',
        phase: 'write',
        message: 'Completion pending.',
        retryable: false,
      },
    });
    const original = ledger.begin(request);
    expect(ledger.counters()).toMatchObject({ accepted: 0, written: 0 });
    expect(ledger.observeProgress(4, 0)).toBeNull();
    expect(ledger.counters()).toMatchObject({
      accepted: 4,
      written: 4,
      discarded: 0,
    });
    expect(ledger.begin(request)).toEqual(original);
    expect(
      ledger.begin({ writeId: 'next', offset: 4, bytes: bytes('e') }).kind,
    ).toBe('rejected');
    expect(ledger.requestFence(4).kind).toBe('rejected');
  });

  it('keeps asynchronous native progress distinct from retained write replies', () => {
    const ledger = ledgerWith();
    ledger.begin({ writeId: 'first', offset: 0, bytes: bytes('abcd') });
    expect(ledger.observeProgress(4, 0)).toBeNull();
    expect(ledger.counters()).toMatchObject({ accepted: 0, written: 0 });
    expect(ledger.settle('first', ack(4, 4, 0)).kind).toBe('settled');
    expect(ledger.counters()).toMatchObject({ accepted: 4, written: 4 });
    expect(
      ledger.begin({ writeId: 'first', offset: 0, bytes: bytes('abcd') }),
    ).toMatchObject({ kind: 'replay', acknowledgement: { writtenBytes: 0 } });
    expect(ledger.observeProgress(4, 1)).toMatchObject({
      code: 'PROTOCOL_VIOLATION',
    });
    expect(ledger.counters()).toMatchObject({
      accepted: 4,
      written: 4,
      discarded: 0,
    });
  });

  it('records cumulative native writes without counting earlier bytes twice', () => {
    const ledger = ledgerWith();
    ledger.begin({ writeId: 'first', offset: 0, bytes: bytes('abcd') });
    expect(ledger.settle('first', ack(4, 4, 2)).kind).toBe('settled');
    ledger.begin({ writeId: 'second', offset: 4, bytes: bytes('efgh') });
    expect(ledger.settle('second', ack(4, 8, 7)).kind).toBe('settled');
    expect(ledger.counters()).toMatchObject({ accepted: 8, written: 7 });
  });

  it.each([
    ack(5, 5, 5),
    ack(4, 5, 4),
    ack(4, 4, 5),
    ack(4, 4, -1),
    { ...ack(4, 4), peerRead: 5 },
  ])('rejects impossible native acknowledgement facts %#', (invalid) => {
    const ledger = ledgerWith();
    ledger.begin({ writeId: 'first', offset: 0, bytes: bytes('abcd') });
    expect(ledger.settle('first', invalid).kind).toBe('rejected');
    expect(ledger.counters()).toMatchObject({ accepted: 0, written: 0 });
  });

  it('accepts a fresh write, settles its acknowledgement and counts it', () => {
    const ledger = ledgerWith();
    const begun = ledger.begin({
      writeId: 'w1',
      offset: 0,
      bytes: bytes('abcd'),
    });
    expect(begun.kind).toBe('fresh');
    const settled = ledger.settle('w1', ack(4, 4));
    expect(settled.kind).toBe('settled');
    expect(ledger.counters()).toEqual({
      accepted: 4,
      written: 4,
      peerRead: null,
      retained: 4,
      discarded: 0,
    });
    expect(ledger.oldestReplayableOffset).toBe(0);
  });

  it('replays an identical retry with its original acknowledgement', () => {
    const ledger = ledgerWith();
    ledger.begin({ writeId: 'w1', offset: 0, bytes: bytes('abcd') });
    ledger.settle('w1', ack(4, 4));
    const replay = ledger.begin({
      writeId: 'w1',
      offset: 0,
      bytes: bytes('abcd'),
    });
    expect(replay.kind).toBe('replay');
    if (replay.kind === 'replay') {
      expect(replay.acknowledgement).toEqual(ack(4, 4));
    }
    expect(ledger.counters().accepted).toBe(4);
  });

  it('rejects a reused ID with different content or offset', () => {
    const ledger = ledgerWith();
    ledger.begin({ writeId: 'w1', offset: 0, bytes: bytes('abcd') });
    ledger.settle('w1', ack(4, 4));
    const different = ledger.begin({
      writeId: 'w1',
      offset: 0,
      bytes: bytes('abce'),
    });
    expect(different.kind).toBe('rejected');
    if (different.kind === 'rejected') {
      expect(different.error.code).toBe('REQUEST_CONFLICT');
    }
    const moved = ledger.begin({
      writeId: 'w1',
      offset: 4,
      bytes: bytes('abcd'),
    });
    expect(moved.kind).toBe('rejected');
  });

  it('rejects a new write that does not continue the accepted prefix', () => {
    const ledger = ledgerWith();
    const result = ledger.begin({
      writeId: 'w1',
      offset: 4,
      bytes: bytes('x'),
    });
    expect(result.kind).toBe('rejected');
    if (result.kind === 'rejected') {
      expect(result.error.code).toBe('STREAM_OFFSET_MISMATCH');
    }
  });

  it('expires a retry below the published horizon', () => {
    const ledger = ledgerWith({ retainedPerDirection: 1 });
    ledger.begin({ writeId: 'w1', offset: 0, bytes: bytes('abcd') });
    ledger.settle('w1', ack(4, 4));
    ledger.begin({ writeId: 'w2', offset: 4, bytes: bytes('efgh') });
    ledger.settle('w2', ack(4, 8));
    expect(ledger.oldestReplayableOffset).toBe(4);
    const expired = ledger.begin({
      writeId: 'w1',
      offset: 0,
      bytes: bytes('abcd'),
    });
    expect(expired.kind).toBe('rejected');
    if (expired.kind === 'rejected') {
      expect(expired.error.code).toBe('WRITE_RETRY_EXPIRED');
    }
  });

  it('keeps one write in flight per direction', () => {
    const ledger = ledgerWith({ retainedPerDirection: 1 });
    expect(
      ledger.begin({ writeId: 'w1', offset: 0, bytes: bytes('a') }).kind,
    ).toBe('fresh');
    const concurrent = ledger.begin({
      writeId: 'w2',
      offset: 0,
      bytes: bytes('b'),
    });
    expect(concurrent.kind).toBe('rejected');
    if (concurrent.kind === 'rejected') {
      expect(concurrent.error.code).toBe('REQUEST_CONFLICT');
      expect(concurrent.error.retryable).toBe(true);
    }
    ledger.settle('w1', ack(1, 1));
    expect(
      ledger.begin({ writeId: 'w2', offset: 1, bytes: bytes('b') }).kind,
    ).toBe('fresh');
  });

  it('refuses bookkeeping before effects when no bounded reservation exists', () => {
    const ledger = ledgerWith({ retainedPerDirection: 0 });
    const refused = ledger.begin({
      writeId: 'w1',
      offset: 0,
      bytes: bytes('a'),
    });
    expect(refused.kind).toBe('rejected');
    if (refused.kind === 'rejected') {
      expect(refused.error.code).toBe('CAPACITY_EXCEEDED');
      expect(refused.error.retryable).toBe(true);
    }
  });

  it('evicts under the byte cap without evicting in-flight reservations', () => {
    const ledger = ledgerWith({
      retainedPerDirection: 100,
      bytesPerDirection: WRITE_RECORD_BYTES * 2,
    });
    for (const [id, offset] of [
      ['w1', 0],
      ['w2', 1],
      ['w3', 2],
    ] as const) {
      expect(
        ledger.begin({ writeId: id, offset, bytes: bytes('x') }).kind,
      ).toBe('fresh');
      ledger.settle(id, ack(1, offset + 1));
    }
    expect(ledger.retainedRecords).toBe(2);
    expect(ledger.oldestReplayableOffset).toBe(1);
  });

  it('keeps a partial acknowledgement and requires a fresh ID for the rest', () => {
    const ledger = ledgerWith();
    ledger.begin({ writeId: 'w1', offset: 0, bytes: bytes('abcd') });
    const settled = ledger.settle('w1', ack(2, 2, 2));
    expect(settled.kind).toBe('settled');
    expect(ledger.counters().accepted).toBe(2);
    expect(
      ledger.begin({ writeId: 'w2', offset: 2, bytes: bytes('cd') }).kind,
    ).toBe('fresh');
  });

  it('never replays an uncertain write', () => {
    const ledger = ledgerWith();
    ledger.begin({ writeId: 'w1', offset: 0, bytes: bytes('abcd') });
    const error: OperationError = {
      code: 'ENDPOINT_BROKEN',
      phase: 'write',
      message: 'the input endpoint failed',
      retryable: false,
      certainty: 'uncertain',
    };
    ledger.uncertain('w1', error);
    const retry = ledger.begin({
      writeId: 'w1',
      offset: 0,
      bytes: bytes('abcd'),
    });
    expect(retry.kind).toBe('rejected');
    if (retry.kind === 'rejected') {
      expect(retry.error.certainty).toBe('uncertain');
    }
    // An unknown accepted tail blocks every fresh write until the direction ends.
    expect(
      ledger.begin({ writeId: 'w2', offset: 0, bytes: bytes('abcd') }).kind,
    ).toBe('rejected');
  });

  it('advances a proved rejection by its exact accepted prefix', () => {
    const ledger = ledgerWith();
    ledger.begin({ writeId: 'w1', offset: 0, bytes: bytes('abcdefgh') });
    const error: OperationError = {
      code: 'NATIVE_ERROR',
      phase: 'write',
      message: 'the data endpoint failed after two frames',
      retryable: false,
      certainty: 'proved',
    };
    const recorded = ledger.reject('w1', {
      acceptedBytes: 4,
      writtenBytes: 2,
      certainty: 'proved',
      error,
    });
    expect(recorded).toMatchObject({
      kind: 'recorded',
      acceptedBytes: 4,
      nextOffset: 4,
      writtenBytes: 2,
      certainty: 'proved',
    });
    expect(ledger.counters()).toMatchObject({ accepted: 4, written: 2 });
    // Identical retry returns the same error and never replays an effect.
    const retry = ledger.begin({
      writeId: 'w1',
      offset: 0,
      bytes: bytes('abcdefgh'),
    });
    expect(retry.kind).toBe('rejected');
    if (retry.kind === 'rejected') {
      expect(retry.error.code).toBe('NATIVE_ERROR');
      expect(retry.error.message).toBe(error.message);
    }
    // Exact continuation at the known prefix is allowed.
    expect(
      ledger.begin({ writeId: 'w2', offset: 4, bytes: bytes('efgh') }).kind,
    ).toBe('fresh');
  });

  it('records a zero-prefix proved rejection without moving the offset', () => {
    const ledger = ledgerWith();
    ledger.begin({ writeId: 'w1', offset: 0, bytes: bytes('abcd') });
    const recorded = ledger.reject('w1', {
      acceptedBytes: 0,
      writtenBytes: 0,
      certainty: 'proved',
      error: {
        code: 'DEADLINE_EXPIRED',
        phase: 'write',
        message: 'the deadline elapsed before the write',
        retryable: false,
        certainty: 'proved',
      },
    });
    expect(recorded).toMatchObject({
      kind: 'recorded',
      acceptedBytes: 0,
      nextOffset: 0,
    });
    expect(
      ledger.begin({ writeId: 'w2', offset: 0, bytes: bytes('abcd') }).kind,
    ).toBe('fresh');
  });

  it('keeps the known prefix and blocks fresh writes on an uncertain tail', () => {
    const ledger = ledgerWith();
    ledger.begin({ writeId: 'w1', offset: 0, bytes: bytes('abcdefgh') });
    const recorded = ledger.reject('w1', {
      acceptedBytes: 4,
      writtenBytes: 0,
      certainty: 'uncertain',
      error: {
        code: 'STREAM_CREDIT_TIMEOUT',
        phase: 'write',
        message: 'no stdin credit before the deadline',
        retryable: false,
        certainty: 'uncertain',
      },
    });
    // Accepted bytes are a fact even when the remaining tail is unknown.
    expect(recorded).toMatchObject({
      kind: 'recorded',
      acceptedBytes: 4,
      nextOffset: 4,
      certainty: 'uncertain',
    });
    expect(ledger.counters().accepted).toBe(4);
    const fresh = ledger.begin({ writeId: 'w2', offset: 4, bytes: bytes('x') });
    expect(fresh.kind).toBe('rejected');
    if (fresh.kind === 'rejected') {
      expect(fresh.error.code).toBe('STREAM_CREDIT_TIMEOUT');
    }
  });

  it('refuses a rejection that is not an exact prefix', () => {
    const ledger = ledgerWith();
    ledger.begin({ writeId: 'w1', offset: 0, bytes: bytes('abcd') });
    const base = {
      writtenBytes: 0,
      certainty: 'proved' as const,
      error: {
        code: 'NATIVE_ERROR' as const,
        phase: 'write' as const,
        message: 'failed',
        retryable: false,
        certainty: 'proved' as const,
      },
    };
    for (const acceptedBytes of [-1, 5]) {
      expect(ledger.reject('w1', { ...base, acceptedBytes })).toMatchObject({
        kind: 'rejected',
        error: { code: 'INTERNAL' },
      });
    }
    expect(
      ledger.reject('w1', { ...base, acceptedBytes: 0, writtenBytes: 9 }),
    ).toMatchObject({ kind: 'rejected', error: { code: 'INTERNAL' } });
    expect(
      ledger.reject('missing', { ...base, acceptedBytes: 0 }),
    ).toMatchObject({
      kind: 'rejected',
      error: { code: 'INTERNAL' },
    });
  });

  it('fences the local writer at the exact final offset', () => {
    const ledger = ledgerWith();
    const wrong = ledger.requestFence(4);
    expect(wrong.kind).toBe('rejected');
    if (wrong.kind === 'rejected') {
      expect(wrong.error.code).toBe('STREAM_OFFSET_MISMATCH');
    }
    const fenced = ledger.requestFence(0);
    expect(fenced.kind).toBe('queued');
    expect(ledger.writeFence).toBe('queued');
    const after = ledger.begin({ writeId: 'w1', offset: 0, bytes: bytes('x') });
    expect(after.kind).toBe('rejected');
    if (after.kind === 'rejected') {
      expect(after.error.code).toBe('STREAM_CLOSED');
    }
    ledger.fenceApplied();
    expect(ledger.writeFence).toBe('applied');
    // The same fence is idempotent and reports its settled state.
    expect(ledger.requestFence(0)).toMatchObject({
      kind: 'applied',
      finalOffset: 0,
    });
    // A different fence is a conflict, never a silent second close.
    const other = ledger.requestFence(1);
    expect(other.kind).toBe('rejected');
    if (other.kind === 'rejected') {
      expect(other.error.code).toBe('REQUEST_CONFLICT');
    }
  });

  it('reports a queued fence again when it has not been applied yet', () => {
    const ledger = ledgerWith();
    expect(ledger.requestFence(0)).toMatchObject({
      kind: 'queued',
      finalOffset: 0,
    });
    expect(ledger.requestFence(0)).toMatchObject({
      kind: 'queued',
      finalOffset: 0,
    });
    ledger.fenceApplied();
    expect(ledger.requestFence(0)).toMatchObject({
      kind: 'applied',
      finalOffset: 0,
    });
  });

  it('bounds the write ID and refuses an empty payload', () => {
    const ledger = ledgerWith({ writeIdMaxBytes: 4 });
    expect(
      ledger.begin({ writeId: '', offset: 0, bytes: bytes('x') }).kind,
    ).toBe('rejected');
    expect(
      ledger.begin({ writeId: 'abcde', offset: 0, bytes: bytes('x') }).kind,
    ).toBe('rejected');
    const empty = ledger.begin({
      writeId: 'a',
      offset: 0,
      bytes: new Uint8Array(0),
    });
    expect(empty.kind).toBe('rejected');
    if (empty.kind === 'rejected') {
      expect(empty.error.code).toBe('ARGUMENT_INVALID');
    }
  });

  it('propagates peer-read facts and keeps retained span exact', () => {
    const ledger = ledgerWith();
    ledger.begin({ writeId: 'w1', offset: 0, bytes: bytes('ab') });
    ledger.settle('w1', {
      acceptedBytes: 2,
      nextOffset: 2,
      writtenBytes: 2,
      peerRead: 2,
    });
    ledger.begin({ writeId: 'w2', offset: 2, bytes: bytes('cd') });
    ledger.settle('w2', ack(2, 4));
    expect(ledger.counters().peerRead).toBe(2);
    expect(ledger.counters().retained).toBe(4);
  });
});

describe('shared write-ledger byte caps', () => {
  const owner = (sessionId: string, brokerInstance = 'broker-cap') => ({
    hostId: 'host-cap',
    brokerInstance,
    sessionId,
    generation: 1,
  });
  function owned(
    sessionId: string,
    caps: { bytesPerSession?: number; bytesGlobal?: number },
    brokerInstance?: string,
  ): WriteLedger {
    const base = createDefaultLimits();
    return new WriteLedger(
      { ...base, writes: { ...base.writes, ...caps } },
      owner(sessionId, brokerInstance),
    );
  }
  function commit(ledger: WriteLedger, writeId: string, offset: number) {
    expect(ledger.begin({ writeId, offset, bytes: bytes('y') }).kind).toBe(
      'fresh',
    );
    ledger.settle(writeId, ack(1, offset + 1));
  }

  it('evicts the oldest completed record across the session under its cap', () => {
    const caps = { bytesPerSession: 2 * WRITE_RECORD_BYTES };
    const first = owned('cap-session', caps);
    const second = owned('cap-session', caps);
    commit(first, 'a-0', 0);
    commit(second, 'b-0', 0);
    commit(second, 'b-1', 1);
    // The session's oldest completed record lived in the other direction.
    expect(first.retainedRecords).toBe(0);
    expect(first.oldestReplayableOffset).toBeNull();
    expect(second.oldestReplayableOffset).toBe(0);
    const expired = second.begin({
      writeId: 'b-x',
      offset: 0,
      bytes: bytes('y'),
    });
    expect(expired.kind).toBe('rejected');
    commit(second, 'b-2', 2);
    expect(second.oldestReplayableOffset).toBe(1);
    const retry = second.begin({
      writeId: 'b-0',
      offset: 0,
      bytes: bytes('y'),
    });
    expect(retry.kind === 'rejected' && retry.error.code).toBe(
      'WRITE_RETRY_EXPIRED',
    );
    // Another session keeps its own budget.
    const other = owned('cap-other', caps);
    commit(other, 'c-0', 0);
    expect(second.retainedRecords).toBe(2);
  });

  it('evicts across sessions under the broker cap', () => {
    const caps = { bytesGlobal: 2 * WRITE_RECORD_BYTES };
    const first = owned('global-a', caps, 'broker-global');
    const second = owned('global-b', caps, 'broker-global');
    commit(first, 'a-0', 0);
    commit(first, 'a-1', 1);
    commit(second, 'b-0', 0);
    expect(first.oldestReplayableOffset).toBe(1);
    expect(first.retainedRecords + second.retainedRecords).toBe(2);
  });

  it('never evicts an in-flight reservation and refuses retryably instead', () => {
    const caps = { bytesPerSession: WRITE_RECORD_BYTES };
    const first = owned('inflight-session', caps);
    const second = owned('inflight-session', caps);
    expect(
      first.begin({ writeId: 'held', offset: 0, bytes: bytes('y') }).kind,
    ).toBe('fresh');
    const refused = second.begin({
      writeId: 'w',
      offset: 0,
      bytes: bytes('y'),
    });
    expect(refused).toMatchObject({
      kind: 'rejected',
      error: {
        code: 'CAPACITY_EXCEEDED',
        retryable: true,
        dimension: 'writes.bytesPerSession',
      },
    });
    first.settle('held', ack(1, 1));
    expect(
      second.begin({ writeId: 'w', offset: 0, bytes: bytes('y') }).kind,
    ).toBe('fresh');
    expect(first.retainedRecords).toBe(0);
  });

  it('releases retained records and shared-budget entries on dispose', () => {
    const caps = { bytesPerSession: 2 * WRITE_RECORD_BYTES };
    // Each closed owner releases its record, so six generations never
    // accumulate past a two-record session cap.
    for (let index = 0; index < 6; index += 1) {
      const ledger = owned('dispose-session', caps);
      expect(
        ledger.begin({
          writeId: 'w',
          offset: 0,
          bytes: bytes('y'),
        }).kind,
      ).toBe('fresh');
      ledger.settle('w', ack(1, 1));
      // Retained while live, then released with its shared-budget entry.
      expect(
        ledger.begin({ writeId: 'w', offset: 0, bytes: bytes('y') }).kind,
      ).toBe('replay');
      expect(ledger.retainedRecords).toBe(1);
      ledger.dispose();
      expect(ledger.retainedRecords).toBe(0);
      expect(ledger.oldestReplayableOffset).toBeNull();
    }
  });

  it('refuses before admission when a shared cap holds no record', () => {
    const refused = owned('zero-global', { bytesGlobal: 0 }).begin({
      writeId: 'w',
      offset: 0,
      bytes: bytes('y'),
    });
    expect(refused).toMatchObject({
      kind: 'rejected',
      error: {
        code: 'CAPACITY_EXCEEDED',
        retryable: true,
        dimension: 'writes.bytesGlobal',
      },
    });
  });
});
