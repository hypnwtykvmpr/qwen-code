/** @license SPDX-License-Identifier: Apache-2.0 */

import { describe, expect, it } from 'vitest';
import {
  parseTerminalSnapshot,
  validateTerminalCloseAck,
  validateTerminalEndFrame,
  validateTerminalReserveAck,
  validateTerminalResizeAck,
  validateTerminalSpawnAck,
  validateTerminalStdinCloseAck,
  validateTerminalStreamAllocation,
} from './native-terminal-protocol.js';
import type {
  TerminalSnapshot,
  TerminalStreamAllocation,
} from './terminal-contract.js';
import type { OperationError } from './types.js';

const context = {
  streams: { input: 11, output: 12 },
  inputSource: 'pipe' as const,
  deadlineNativeMs: 100,
};

type MutableSnapshot = {
  -readonly [K in keyof TerminalSnapshot]: TerminalSnapshot[K];
};

function snapshot(): MutableSnapshot {
  return {
    version: 1,
    revision: 1,
    streams: { ...context.streams },
    launch: { state: 'launched', pid: 42, error: null },
    geometry: { cols: 80, rows: 24, requestId: 'spawn' },
    console: {
      kind: 'conpty',
      creation: 'created',
      closeRequested: false,
      closeReturned: false,
    },
    input: {
      source: 'pipe',
      counters: {
        accepted: 8,
        written: 3,
        discarded: 0,
        retained: 0,
        peerRead: null,
      },
      fence: { finalOffset: 10, fence: 'queued' },
      closed: false,
      discarded: null,
    },
    output: {
      readOffset: 7,
      acknowledgedOffset: 2,
      end: { kind: 'eof', finalOffset: 7 },
      closed: true,
      discarded: null,
    },
    control: { active: null, queued: [] },
    closes: [],
    interrupt: 'not-requested',
    decision: null,
    failure: null,
    exit: null,
    deadline: null,
    cleanup: {
      scope: 'job',
      complete: false,
      certainty: 'uncertain',
      pending: ['terminal-input'],
    },
  };
}

describe('terminal end frame proof boundaries', () => {
  const expected = {
    epoch: 1,
    operationId: 'op',
    streamNumber: 12,
    header: {
      direction: 'out' as const,
      streamNumber: 12,
      byteOffset: 7,
      incarnationEpoch: 1,
    },
  };
  const message = {
    v: 1,
    epoch: 1,
    kind: 'eof',
    operationId: 'op',
    streamNumber: 12,
    direction: 'out',
    fact: {
      kind: 'forced-close',
      observedOffset: 7,
      atNativeMs: 20,
      cause: 'cancel-discard',
    },
  };

  it('projects the actual end kind without retaining wire-only time', () => {
    expect(validateTerminalEndFrame(message, expected)).toEqual({
      ok: true,
      value: {
        kind: 'forced-close',
        observedOffset: 7,
        cause: 'cancel-discard',
      },
    });
    expect(
      validateTerminalEndFrame(
        { ...message, fact: { kind: 'eof', finalOffset: 7, atNativeMs: 20 } },
        expected,
      ),
    ).toEqual({ ok: true, value: { kind: 'eof', finalOffset: 7 } });
  });

  it('rejects missing, malformed or mismatched identity and end evidence', () => {
    for (const invalid of [
      null,
      { ...message, v: 2 },
      { ...message, epoch: 2 },
      { ...message, kind: 'terminal-state' },
      { ...message, operationId: 'other' },
      { ...message, streamNumber: 11 },
      { ...message, direction: 'in' },
      { ...message, fact: null },
      { ...message, fact: { ...message.fact, kind: 'closed' } },
      { ...message, fact: { ...message.fact, atNativeMs: undefined } },
      { ...message, fact: { ...message.fact, atNativeMs: -1 } },
      {
        ...message,
        fact: { ...message.fact, atNativeMs: Number.MAX_SAFE_INTEGER + 1 },
      },
      { ...message, fact: { ...message.fact, observedOffset: 8 } },
      { ...message, fact: { ...message.fact, cause: 'unknown' } },
      { ...message, fact: { kind: 'eof', finalOffset: 8, atNativeMs: 20 } },
    ])
      expect(validateTerminalEndFrame(invalid, expected).ok).toBe(false);
    for (const header of [
      { ...expected.header, direction: 'in' as const },
      { ...expected.header, streamNumber: 11 },
      { ...expected.header, incarnationEpoch: 2 },
      { ...expected.header, byteOffset: -1 },
      { ...expected.header, byteOffset: Number.MAX_SAFE_INTEGER + 1 },
    ])
      expect(
        validateTerminalEndFrame(message, { ...expected, header }).ok,
      ).toBe(false);
  });
});

describe('terminal snapshot proof boundaries', () => {
  it('allows queued fence ahead of native acceptance and acknowledgements after EOF', () => {
    const value = snapshot();
    expect(parseTerminalSnapshot(value, context)).toEqual({ ok: true, value });
  });

  it('requires a zero fence for closed-owned input, even while queued', () => {
    const value = snapshot();
    value.input = {
      ...value.input,
      source: 'closed',
      counters: {
        accepted: 0,
        written: 0,
        discarded: 0,
        retained: 0,
        peerRead: null,
      },
      fence: { finalOffset: 1, fence: 'queued' },
    };
    const closedContext = { ...context, inputSource: 'closed' as const };
    expect(parseTerminalSnapshot(value, closedContext).ok).toBe(false);
    value.input = {
      ...value.input,
      fence: { finalOffset: 0, fence: 'queued' },
    };
    expect(parseTerminalSnapshot(value, closedContext).ok).toBe(true);
  });

  it('keeps a failed decision distinct from a still-pending launch barrier', () => {
    const value = snapshot();
    const error: OperationError = {
      code: 'INTERNAL',
      phase: 'launch',
      message: 'creation failed',
      retryable: false,
    };
    value.geometry = null;
    value.console = { ...value.console, creation: 'pending' };
    value.control = {
      active: { requestId: 'spawn', kind: 'spawn-terminal' },
      queued: [],
    };
    value.launch = { state: 'failed', pid: null, error };
    value.failure = error;
    value.decision = { cause: 'failed', atNativeMs: 10, error };
    expect(parseTerminalSnapshot(value, context).ok).toBe(false);
    value.launch = { state: 'creating', pid: null, error: null };
    expect(parseTerminalSnapshot(value, context).ok).toBe(true);
    value.console = { ...value.console, creation: 'failed' };
    value.launch = { state: 'failed', pid: null, error };
    expect(parseTerminalSnapshot(value, context).ok).toBe(false);
    value.control = { active: null, queued: [] };
    expect(parseTerminalSnapshot(value, context).ok).toBe(true);
  });

  it('requires whole-close intent in every recovery snapshot, not only its ack', () => {
    const value = snapshot();
    value.closes = [
      {
        requestId: 'close',
        direction: null,
        requestedFinalOffset: 10,
        finalOffset: 10,
        drainDeadlineNativeMs: 200,
        closedDirections: [],
        error: null,
      },
    ];
    value.control = {
      active: { requestId: 'close', kind: 'terminal-close' },
      queued: [],
    };
    expect(parseTerminalSnapshot(value, context).ok).toBe(false);
    value.console = { ...value.console, closeRequested: true };
    expect(parseTerminalSnapshot(value, context).ok).toBe(true);
  });

  it.each([
    [
      'foreign stream',
      (s: MutableSnapshot) => {
        s.streams = { input: 11, output: 13 };
      },
    ],
    [
      'unobserved EOF bytes',
      (s: MutableSnapshot) => {
        s.output = { ...s.output, end: { kind: 'eof', finalOffset: 8 } };
      },
    ],
    [
      'fence applied before native prefix settles',
      (s: MutableSnapshot) => {
        s.input = { ...s.input, fence: { finalOffset: 10, fence: 'applied' } };
      },
    ],
    [
      'invented complete cleanup',
      (s: MutableSnapshot) => {
        s.cleanup = {
          scope: 'job',
          complete: true,
          certainty: 'proved',
          pending: [],
        };
      },
    ],
    [
      'deadline observed before due',
      (s: MutableSnapshot) => {
        s.deadline = { deadlineNativeMs: 100, atNativeMs: 99 };
        s.decision = { cause: 'deadline', atNativeMs: 99, error: null };
      },
    ],
    [
      'exit decision without raw exit',
      (s: MutableSnapshot) => {
        s.decision = { cause: 'exited', atNativeMs: 10, error: null };
      },
    ],
  ])('rejects %s', (_label, mutate) => {
    const value = snapshot();
    mutate(value);
    expect(parseTerminalSnapshot(value, context).ok).toBe(false);
  });

  it.each([
    [
      'unsafe counter',
      (s: MutableSnapshot) => {
        s.input = {
          ...s.input,
          counters: {
            ...s.input.counters,
            accepted: Number.MAX_SAFE_INTEGER + 1,
          },
        };
      },
    ],
    [
      'overlapping accounting',
      (s: MutableSnapshot) => {
        s.input = {
          ...s.input,
          counters: { ...s.input.counters, written: 7, discarded: 2 },
        };
      },
    ],
    [
      'acceptance beyond fence',
      (s: MutableSnapshot) => {
        s.input = { ...s.input, fence: { finalOffset: 7, fence: 'queued' } };
      },
    ],
    [
      'raw exit for uncreated child',
      (s: MutableSnapshot) => {
        s.launch = { state: 'not-launched', pid: null, error: null };
        s.exit = {
          exitCode: 0,
          signal: null,
          atNativeMs: 9,
          certainty: 'proved',
        };
      },
    ],
    [
      'early exited decision',
      (s: MutableSnapshot) => {
        s.exit = {
          exitCode: 0,
          signal: null,
          atNativeMs: 11,
          certainty: 'proved',
        };
        s.decision = { cause: 'exited', atNativeMs: 10, error: null };
      },
    ],
    [
      'deadline from another schedule',
      (s: MutableSnapshot) => {
        s.deadline = { deadlineNativeMs: 90, atNativeMs: 100 };
        s.decision = { cause: 'deadline', atNativeMs: 100, error: null };
      },
    ],
    [
      'failed without real error',
      (s: MutableSnapshot) => {
        s.decision = { cause: 'failed', atNativeMs: 10, error: null };
      },
    ],
    [
      'close returned without creation',
      (s: MutableSnapshot) => {
        s.console = {
          ...s.console,
          creation: 'failed',
          closeRequested: true,
          closeReturned: true,
        };
      },
    ],
    [
      'duplicate queued resize',
      (s: MutableSnapshot) => {
        s.control = {
          active: null,
          queued: [
            { kind: 'terminal-resize', requestId: 'a' },
            { kind: 'terminal-resize', requestId: 'b' },
          ],
        };
      },
    ],
    [
      'borrowed control while complete',
      (s: MutableSnapshot) => {
        s.cleanup = {
          scope: 'job',
          complete: true,
          certainty: 'proved',
          pending: [],
        };
        s.control = {
          active: { kind: 'terminal-resize', requestId: 'resize' },
          queued: [],
        };
      },
    ],
  ])('rejects %s', (_label, mutate) => {
    const value = snapshot();
    mutate(value);
    expect(parseTerminalSnapshot(value, context).ok).toBe(false);
  });

  it('retains exact input fragments without merging published records', () => {
    const value = snapshot();
    value.input = {
      ...value.input,
      counters: { ...value.input.counters, discarded: 5 },
      fence: { finalOffset: 8, fence: 'applied' },
      closed: true,
      discarded: {
        streamNumber: 11,
        direction: 'in',
        nextCursor: null,
        truncated: false,
        retainedRanges: 2,
        ranges: [
          {
            streamNumber: 11,
            direction: 'in',
            start: 3,
            end: 5,
            cause: 'cancel-discard',
          },
          {
            streamNumber: 11,
            direction: 'in',
            start: 5,
            end: 8,
            cause: 'cancel-discard',
          },
        ],
      },
    };
    expect(parseTerminalSnapshot(value, context)).toEqual({ ok: true, value });
    value.input.discarded!.ranges[1]!.start = 4;
    expect(parseTerminalSnapshot(value, context).ok).toBe(false);
  });

  it('rejects sparse and truncated discard evidence, and unobserved suffixes', () => {
    for (const ranges of [
      new Array(1),
      [
        {
          streamNumber: 12,
          direction: 'out',
          start: 2,
          end: 8,
          cause: 'stream-reset',
        },
      ],
    ]) {
      const value = {
        ...snapshot(),
        output: {
          ...snapshot().output,
          discarded: {
            streamNumber: 12,
            direction: 'out',
            nextCursor: null,
            truncated: false,
            retainedRanges: 1,
            ranges,
          },
        },
      };
      expect(parseTerminalSnapshot(value, context).ok).toBe(false);
    }
    const value = {
      ...snapshot(),
      output: {
        ...snapshot().output,
        discarded: {
          streamNumber: 12,
          direction: 'out',
          nextCursor: 'cursor',
          truncated: true,
          retainedRanges: 1,
          ranges: [
            {
              streamNumber: 12,
              direction: 'out',
              start: 2,
              end: 7,
              cause: 'stream-reset',
            },
          ],
        },
      },
    };
    expect(parseTerminalSnapshot(value, context).ok).toBe(false);
  });

  it('does not turn absent cleanup or end members into settled proof', () => {
    const value = snapshot();
    const missingCleanup = {
      ...value,
      cleanup: { scope: 'job', complete: false },
    };
    expect(parseTerminalSnapshot(missingCleanup, context).ok).toBe(false);
    const missingEnd = {
      ...value,
      output: {
        readOffset: 0,
        acknowledgedOffset: 0,
        closed: false,
        discarded: null,
      },
    };
    expect(parseTerminalSnapshot(missingEnd, context).ok).toBe(false);
  });

  it('accepts the unix-pty console variant with the same creation and geometry invariants', () => {
    const value = snapshot();
    value.console = {
      kind: 'unix-pty',
      creation: 'created',
      closeRequested: false,
      closeReturned: false,
    };
    expect(parseTerminalSnapshot(value, context).ok).toBe(true);
    const invalid = snapshot();
    invalid.console = {
      kind: 'unix-pty',
      creation: 'created',
      closeRequested: false,
      closeReturned: true,
    };
    expect(parseTerminalSnapshot(invalid, context).ok).toBe(false);
  });

  it('rejects an unknown console kind', () => {
    const value = snapshot();
    (value.console as { kind: string }).kind = 'conpty-v2';
    expect(parseTerminalSnapshot(value, context).ok).toBe(false);
  });

  it('keeps the declared cleanup scope and rejects an unknown one', () => {
    for (const scope of ['job', 'process-group', 'cgroup'] as const) {
      const value = snapshot();
      (value.cleanup as { scope: string }).scope = scope;
      const parsed = parseTerminalSnapshot(value, context);
      expect(parsed.ok).toBe(true);
      if (parsed.ok) expect(parsed.value.cleanup.scope).toBe(scope);
    }
    const value = snapshot();
    (value.cleanup as { scope: string }).scope = 'container';
    expect(parseTerminalSnapshot(value, context).ok).toBe(false);
  });

  it('keeps the cleanup predicate leaves the normalizer derived', () => {
    const value = snapshot();
    const predicates = {
      termination: 'requested' as const,
      ownedScope: 'active' as const,
      pendingIo: 'pending' as const,
      finalization: 'pending' as const,
    };
    value.cleanup = {
      scope: 'process-group',
      complete: false,
      certainty: 'uncertain',
      pending: ['terminal-output'],
      predicates,
    };
    const parsed = parseTerminalSnapshot(value, context);
    expect(parsed.ok).toBe(true);
    if (parsed.ok) expect(parsed.value.cleanup.predicates).toEqual(predicates);
  });

  it('parses creation before a child exists without inventing geometry or EOF', () => {
    const value = snapshot();
    value.launch = { state: 'creating', pid: null, error: null };
    value.geometry = null;
    value.console = {
      kind: 'conpty',
      creation: 'pending',
      closeRequested: false,
      closeReturned: false,
    };
    value.input = {
      ...value.input,
      counters: {
        accepted: 0,
        written: 0,
        retained: 0,
        discarded: 0,
        peerRead: null,
      },
      fence: null,
    };
    value.output = {
      readOffset: 0,
      acknowledgedOffset: 0,
      closed: false,
      end: null,
      discarded: null,
    };
    value.control = {
      active: { kind: 'spawn-terminal', requestId: 'spawn' },
      queued: [],
    };
    expect(parseTerminalSnapshot(value, context)).toEqual({ ok: true, value });
  });

  it('returns independent records and preserves normalized error provenance', () => {
    const value = snapshot();
    value.failure = nativeError;
    const result = parseTerminalSnapshot(value, context);
    expect(result.ok).toBe(true);
    if (!result.ok) return;
    expect(result.value.failure).toEqual(nativeError);
    expect(result.value).not.toBe(value);
    expect(result.value.input.counters).not.toBe(value.input.counters);
  });

  it('keeps exact discard arithmetic near the safe integer ceiling', () => {
    const value = snapshot();
    const limit = Number.MAX_SAFE_INTEGER;
    value.input = {
      ...value.input,
      counters: {
        accepted: limit,
        written: limit - 5,
        discarded: 5,
        retained: 0,
        peerRead: null,
      },
      fence: { finalOffset: limit, fence: 'applied' },
      discarded: {
        streamNumber: 11,
        direction: 'in',
        nextCursor: null,
        truncated: false,
        retainedRanges: 2,
        ranges: [
          {
            streamNumber: 11,
            direction: 'in',
            start: limit - 5,
            end: limit - 3,
            cause: 'cancel-discard',
          },
          {
            streamNumber: 11,
            direction: 'in',
            start: limit - 3,
            end: limit,
            cause: 'cancel-discard',
          },
        ],
      },
    };
    expect(parseTerminalSnapshot(value, context)).toEqual({ ok: true, value });
  });

  it('does not convert ownership completion after failure into missing raw or transfer proof', () => {
    const value = snapshot();
    value.failure = nativeError;
    value.decision = { cause: 'failed', atNativeMs: 20, error: nativeError };
    value.console = {
      ...value.console,
      closeRequested: true,
      closeReturned: true,
    };
    value.input = { ...value.input, closed: true };
    value.output = {
      ...value.output,
      closed: true,
      end: null,
      acknowledgedOffset: 7,
    };
    value.cleanup = {
      scope: 'job',
      complete: true,
      certainty: 'proved',
      pending: [],
    };
    const result = parseTerminalSnapshot(value, context);
    expect(result).toEqual({ ok: true, value });
    if (!result.ok) return;
    expect(result.value.exit).toBeNull();
    expect(result.value.output.end).toBeNull();
    expect(result.value.input.fence?.fence).toBe('queued');
    expect(result.value.input.counters.discarded).toBe(0);
    expect(
      parseTerminalSnapshot(
        { ...value, output: { ...value.output, acknowledgedOffset: 2 } },
        context,
      ).ok,
    ).toBe(false);
    expect(
      parseTerminalSnapshot(
        {
          ...value,
          control: {
            active: { kind: 'terminal-close', requestId: 'close' },
            queued: [],
          },
        },
        context,
      ).ok,
    ).toBe(false);
    expect(
      parseTerminalSnapshot(
        {
          ...value,
          failure: null,
          decision: { cause: 'cancelled', atNativeMs: 20, error: null },
        },
        context,
      ).ok,
    ).toBe(false);
  });

  it('preserves a deadline decision while a later raw exit arrives', () => {
    const value = snapshot();
    value.deadline = { deadlineNativeMs: 100, atNativeMs: 101 };
    value.decision = { cause: 'deadline', atNativeMs: 101, error: null };
    value.exit = {
      exitCode: 0,
      signal: null,
      atNativeMs: 120,
      certainty: 'proved',
    };
    expect(parseTerminalSnapshot(value, context)).toEqual({ ok: true, value });
    expect(
      parseTerminalSnapshot(value, {
        streams: context.streams,
        inputSource: 'pipe',
      }).ok,
    ).toBe(false);
  });

  it('accepts fully observed natural settlement independently of command success', () => {
    const value = snapshot();
    value.exit = {
      exitCode: 2,
      signal: null,
      atNativeMs: 20,
      certainty: 'proved',
    };
    value.decision = { cause: 'exited', atNativeMs: 20, error: null };
    value.console = {
      ...value.console,
      closeRequested: true,
      closeReturned: true,
    };
    value.input = {
      ...value.input,
      counters: { ...value.input.counters, written: 8 },
      fence: { finalOffset: 8, fence: 'applied' },
      closed: true,
    };
    value.output = { ...value.output, acknowledgedOffset: 7 };
    value.cleanup = {
      scope: 'job',
      complete: true,
      certainty: 'proved',
      pending: [],
    };
    expect(parseTerminalSnapshot(value, context)).toEqual({ ok: true, value });
  });

  it('bounds full control and close arrays before parsing their elements', () => {
    const tooManyControls = {
      ...snapshot(),
      control: {
        active: null,
        queued: new Array(3).fill({
          requestId: 'resize',
          kind: 'terminal-resize',
        }),
      },
    };
    expect(parseTerminalSnapshot(tooManyControls, context).ok).toBe(false);
    expect(
      parseTerminalSnapshot(
        { ...snapshot(), closes: new Array(4).fill(null) },
        context,
      ).ok,
    ).toBe(false);
    expect(
      parseTerminalSnapshot(
        { ...snapshot(), control: { active: null, queued: new Array(1) } },
        context,
      ).ok,
    ).toBe(false);
  });

  it('rejects unmapped native error codes and malformed nested error metadata', () => {
    expect(
      parseTerminalSnapshot(
        { ...snapshot(), failure: { ...nativeError, code: 'WIN32_ERROR' } },
        context,
      ).ok,
    ).toBe(false);
    expect(
      parseTerminalSnapshot(
        { ...snapshot(), failure: { ...nativeError, nativeCode: Number.NaN } },
        context,
      ).ok,
    ).toBe(false);
    expect(
      parseTerminalSnapshot(
        {
          ...snapshot(),
          failure: { ...nativeError, alternatives: new Array(2) },
        },
        context,
      ).ok,
    ).toBe(false);
  });
});

const nativeError: OperationError = {
  code: 'NATIVE_ERROR',
  phase: 'running',
  message: 'native wait failed',
  retryable: false,
  certainty: 'uncertain',
  nativeCode: 5,
};
const identity = {
  epoch: 3,
  requestId: 'spawn',
  operationId: 'operation',
  reservationId: 7,
};
const expectation = {
  ...context,
  ...identity,
  geometry: { cols: 80, rows: 24 },
};

function reply(kind: string, terminal = snapshot()) {
  return { v: 1, kind, ...identity, accepted: true, error: null, terminal };
}

describe('terminal reply identity and command evidence', () => {
  it('requires reserve feature, pair, geometry and bounded aggregate credit', () => {
    const expected = {
      ...identity,
      workerIncarnation: 'worker',
      geometry: { cols: 80, rows: 24 },
      dataFrameMax: 16,
      socketHighWaterMark: 32,
    };
    const value = {
      v: 1,
      kind: 'reserve-ack',
      ...identity,
      terminalProtocol: 1,
      terminal: { cols: 80, rows: 24, streams: context.streams },
      outputCredit: { producerBufferedBytes: 64, maxBatchBytes: 16 },
    };
    expect(validateTerminalReserveAck(value, expected)).toEqual({
      ok: true,
      value: {
        reservationId: 7,
        streams: context.streams,
        geometry: expected.geometry,
        outputCredit: { producerBufferedBytes: 112, maxBatchBytes: 16 },
      },
    });
    for (const invalid of [
      { ...value, terminalProtocol: undefined },
      { ...value, reservationId: '7' },
      { ...value, requestId: 'other' },
      { ...value, graph: {} },
      {
        ...value,
        terminal: { ...value.terminal, streams: { input: 11, output: 11 } },
      },
      {
        ...value,
        outputCredit: {
          producerBufferedBytes: Number.MAX_SAFE_INTEGER,
          maxBatchBytes: 16,
        },
      },
      {
        ...value,
        outputCredit: { producerBufferedBytes: 64, maxBatchBytes: 17 },
      },
    ])
      expect(validateTerminalReserveAck(invalid, expected).ok).toBe(false);
    expect(
      validateTerminalReserveAck(
        {
          v: 1,
          kind: 'reserve-ack',
          ...identity,
          accepted: false,
          error: nativeError,
        },
        expected,
      ),
    ).toEqual({ ok: false, error: nativeError });
    expect(
      validateTerminalReserveAck(
        {
          v: 1,
          kind: 'reserve-ack',
          ...identity,
          accepted: false,
          error: null,
        },
        expected,
      ).ok,
    ).toBe(false);
    expect(
      validateTerminalReserveAck({ ...value, accepted: 'yes' }, expected).ok,
    ).toBe(false);
  });

  it('distinguishes accepted launch from a refused late child requiring cleanup', () => {
    expect(
      validateTerminalSpawnAck(reply('spawn-terminal-ack'), expectation).ok,
    ).toBe(true);
    const refused = {
      ...reply('spawn-terminal-ack'),
      accepted: false,
      error: nativeError,
    };
    expect(validateTerminalSpawnAck(refused, expectation)).toEqual({
      ok: true,
      value: {
        accepted: false,
        error: nativeError,
        terminal: refused.terminal,
      },
    });
    expect(
      validateTerminalSpawnAck({ ...refused, error: null }, expectation).ok,
    ).toBe(false);
    expect(
      validateTerminalSpawnAck(
        { ...reply('spawn-terminal-ack'), reservationId: 8 },
        expectation,
      ).ok,
    ).toBe(false);
    const pending = snapshot();
    pending.launch = { state: 'creating', pid: null, error: null };
    expect(
      validateTerminalSpawnAck(
        reply('spawn-terminal-ack', pending),
        expectation,
      ).ok,
    ).toBe(false);
  });

  it('accepts an absent native code but refuses an explicit null', () => {
    const withoutNative = {
      code: 'NATIVE_CONSOLE_FAILED',
      phase: 'launch',
      message: 'CreatePseudoConsole is unavailable',
      retryable: false,
      certainty: 'proved',
    };
    const refused = {
      ...reply('spawn-terminal-ack'),
      accepted: false,
      error: withoutNative,
    };
    const parsed = validateTerminalSpawnAck(refused, expectation);
    expect(parsed.ok).toBe(true);
    if (parsed.ok) {
      expect(parsed.value.error).toMatchObject(withoutNative);
      expect(Object.hasOwn(parsed.value.error ?? {}, 'nativeCode')).toBe(false);
    }
    // The producer omits the key; an explicit null is still a malformed frame.
    expect(
      validateTerminalSpawnAck(
        { ...refused, error: { ...withoutNative, nativeCode: null } },
        expectation,
      ).ok,
    ).toBe(false);
  });

  it('validates all snapshot fields even when a command was refused', () => {
    const malformed = {
      ...reply('terminal-resize-ack'),
      accepted: false,
      applied: false,
      cols: 80,
      rows: 24,
      error: nativeError,
      terminal: { ...snapshot(), revision: 0 },
    };
    expect(validateTerminalResizeAck(malformed, expectation).ok).toBe(false);
  });

  it('allows shrinking and an old resize result with newer snapshot geometry', () => {
    const value = reply('terminal-resize-ack');
    value.terminal.geometry = {
      cols: 100,
      rows: 40,
      requestId: 'later-resize',
    };
    expect(
      validateTerminalResizeAck(
        { ...value, applied: true, cols: 40, rows: 20 },
        { ...expectation, geometry: { cols: 40, rows: 20 } },
      ).ok,
    ).toBe(true);
    expect(
      validateTerminalResizeAck(
        { ...value, applied: false, cols: 100, rows: 40 },
        { ...expectation, geometry: { cols: 40, rows: 20 } },
      ).ok,
    ).toBe(true);
    expect(
      validateTerminalResizeAck(
        { ...value, applied: true, cols: 41, rows: 20 },
        { ...expectation, geometry: { cols: 40, rows: 20 } },
      ).ok,
    ).toBe(false);
    expect(
      validateTerminalResizeAck(
        { ...value, applied: false, cols: 40, rows: 20 },
        { ...expectation, geometry: { cols: 40, rows: 20 } },
      ).ok,
    ).toBe(false);
    expect(
      validateTerminalResizeAck(
        {
          ...value,
          accepted: false,
          error: nativeError,
          applied: true,
          cols: 40,
          rows: 20,
        },
        { ...expectation, geometry: { cols: 40, rows: 20 } },
      ).ok,
    ).toBe(false);
  });

  it('requires exact close intent and shared pipe fence without claiming it applied', () => {
    const value = reply('terminal-close-ack');
    value.terminal.closes = [
      {
        requestId: identity.requestId,
        direction: 'in',
        requestedFinalOffset: 10,
        finalOffset: 10,
        drainDeadlineNativeMs: 120,
        closedDirections: [],
        error: null,
      },
    ];
    const expected = {
      ...expectation,
      streamNumber: 11,
      direction: 'in' as const,
      finalOffset: 10,
      drainDeadlineNativeMs: 120,
    };
    expect(validateTerminalCloseAck(value, expected).ok).toBe(true);
    expect(
      validateTerminalCloseAck(value, { ...expected, streamNumber: 12 }).ok,
    ).toBe(false);
    expect(
      validateTerminalCloseAck(value, {
        ...expected,
        drainDeadlineNativeMs: 121,
      }).ok,
    ).toBe(false);
    expect(
      validateTerminalCloseAck({ ...value, terminal: snapshot() }, expected).ok,
    ).toBe(false);
    const whole = {
      ...value,
      terminal: {
        ...value.terminal,
        closes: value.terminal.closes.map((entry) => ({
          ...entry,
          direction: null,
        })),
      },
    };
    expect(
      validateTerminalCloseAck(whole, {
        ...expected,
        streamNumber: 12,
        direction: null,
      }).ok,
    ).toBe(false);
    whole.terminal.console = {
      ...whole.terminal.console,
      closeRequested: true,
    };
    expect(
      validateTerminalCloseAck(whole, {
        ...expected,
        streamNumber: 12,
        direction: null,
      }).ok,
    ).toBe(true);
    const stdinReply = {
      ...reply('close-ack'),
      streamNumber: 11,
      direction: 'in',
      finalOffset: 10,
      acceptedBytes: 8,
      writtenBytes: 3,
      discardedBytes: 0,
      fence: 'queued',
    };
    expect(validateTerminalStdinCloseAck(stdinReply, expected).ok).toBe(true);
    expect(
      validateTerminalStdinCloseAck(
        { ...stdinReply, fence: 'applied' },
        expected,
      ).ok,
    ).toBe(false);
    expect(
      validateTerminalStdinCloseAck(
        { ...stdinReply, acceptedBytes: 10 },
        expected,
      ).ok,
    ).toBe(false);
  });

  it('discriminates scoped stdin-close refusal from a successful fence', () => {
    const expected = {
      ...expectation,
      streamNumber: 11,
      direction: 'in' as const,
      finalOffset: 12,
      drainDeadlineNativeMs: 120,
    };
    const refusal = { ...nativeError, phase: 'close' as const };
    const value = {
      ...reply('close-ack'),
      streamNumber: 11,
      direction: 'in',
      finalOffset: 12,
      acceptedBytes: 8,
      writtenBytes: 3,
      discardedBytes: 0,
      accepted: false,
      error: refusal,
      fence: null,
    };
    for (const priorFence of [
      null,
      { finalOffset: 10, fence: 'queued' as const },
    ]) {
      value.terminal.input = { ...value.terminal.input, fence: priorFence };
      expect(validateTerminalStdinCloseAck(value, expected)).toEqual({
        ok: true,
        value: {
          accepted: false,
          error: refusal,
          finalOffset: 12,
          acceptedBytes: 8,
          writtenBytes: 3,
          discardedBytes: 0,
          fence: null,
          terminal: value.terminal,
        },
      });
    }
    for (const invalid of [
      { ...value, accepted: 'false' },
      { ...value, accepted: undefined },
      { ...value, error: null },
      { ...value, error: { ...refusal, phase: 'launch' } },
      { ...value, error: { ...refusal, retryable: 'no' } },
      { ...value, fence: 'queued' },
      { ...value, acceptedBytes: 9 },
      { ...value, requestId: 'another' },
      { ...value, terminal: null },
    ])
      expect(validateTerminalStdinCloseAck(invalid, expected).ok).toBe(false);

    const success = {
      ...value,
      accepted: true,
      error: null,
      finalOffset: 10,
      fence: 'queued',
    };
    const successExpected = { ...expected, finalOffset: 10 };
    expect(validateTerminalStdinCloseAck(success, successExpected).ok).toBe(
      true,
    );
    const { accepted: _accepted, error: _error, ...legacy } = success;
    expect(validateTerminalStdinCloseAck(legacy, successExpected).ok).toBe(
      true,
    );
    expect(
      validateTerminalStdinCloseAck(
        { ...success, accepted: false },
        successExpected,
      ).ok,
    ).toBe(false);
  });

  it('accepts native file fencing but rejects an externally supplied file offset', () => {
    const value = reply('terminal-close-ack');
    value.terminal.input = {
      ...value.terminal.input,
      source: 'file',
      fence: { finalOffset: 8, fence: 'queued' },
    };
    value.terminal.closes = [
      {
        requestId: identity.requestId,
        direction: null,
        requestedFinalOffset: null,
        finalOffset: 8,
        drainDeadlineNativeMs: 120,
        closedDirections: [],
        error: null,
      },
    ];
    value.terminal.console = {
      ...value.terminal.console,
      closeRequested: true,
    };
    const expected = {
      ...expectation,
      inputSource: 'file' as const,
      streamNumber: 12,
      direction: null,
      finalOffset: null,
      drainDeadlineNativeMs: 120,
    };
    expect(validateTerminalCloseAck(value, expected).ok).toBe(true);
    expect(
      validateTerminalCloseAck(value, { ...expected, finalOffset: 8 }).ok,
    ).toBe(false);
  });

  it('does not accept byte media, aliases or another generation in terminal StreamRefs', () => {
    const owner = {
      hostId: 'host',
      brokerInstance: 'broker',
      sessionId: 'session',
      generation: 1,
    };
    const common = {
      owner,
      workerIncarnation: 'worker',
      operationId: 'operation',
      endpointId: null,
      media: 'terminal' as const,
      halfClose: 'unsupported' as const,
      finalOffset: null,
    };
    const value: TerminalStreamAllocation = {
      reservationId: 7,
      terminalProtocol: 1,
      workerIncarnation: 'worker',
      geometry: { cols: 80, rows: 24 },
      outputCredit: { producerBufferedBytes: 112, maxBatchBytes: 16 },
      input: {
        ...common,
        streamNumber: 11,
        kind: 'terminal-input',
        direction: 'in',
      },
      output: {
        ...common,
        streamNumber: 12,
        kind: 'terminal-output',
        direction: 'out',
      },
    };
    const expected = {
      owner,
      workerIncarnation: 'worker',
      operationId: 'operation',
    };
    expect(validateTerminalStreamAllocation(value, expected)).toEqual({
      ok: true,
      value,
    });
    expect(
      validateTerminalStreamAllocation(
        { ...value, output: { ...value.output, media: 'bytes' } },
        expected,
      ).ok,
    ).toBe(false);
    expect(
      validateTerminalStreamAllocation(
        { ...value, output: { ...value.output, streamNumber: 11 } },
        expected,
      ).ok,
    ).toBe(false);
    expect(
      validateTerminalStreamAllocation(
        {
          ...value,
          output: { ...value.output, owner: { ...owner, generation: 2 } },
        },
        expected,
      ).ok,
    ).toBe(false);
  });
});
