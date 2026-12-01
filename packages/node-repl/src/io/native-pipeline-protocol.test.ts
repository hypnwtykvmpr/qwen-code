/**
 * @license
 * SPDX-License-Identifier: Apache-2.0
 */

import { describe, expect, it } from 'vitest';

import {
  parsePipelineDeadlineFact,
  parsePipelineStageExit,
  pipelineReserveStages,
  pipelineSpawnStages,
  samePipelineDeadlineFact,
  sameStageExit,
  validatePipelineDeadlineAck,
  validatePipelineFinalExit,
  validatePipelineLaunch,
  validatePipelineReserveAck,
  parsePipelineSpawnReply,
} from './native-pipeline-protocol.js';
import type {
  PipelineLaunchConfig,
  PipelineStageExitFact,
} from './pipeline-contract.js';
import type { Owner } from './types.js';

const owner: Owner = {
  hostId: 'host',
  brokerInstance: 'broker',
  sessionId: 'session',
  generation: 1,
};

function config(
  overrides: Partial<PipelineLaunchConfig> = {},
): PipelineLaunchConfig {
  return {
    owner,
    configVersion: 1,
    stages: [
      {
        index: 0,
        program: 'a.exe',
        argv: ['--x'],
        cwd: 'C:\\one',
        env: { A: '1' },
        stderr: {},
        deadlineNativeMs: null,
      },
      {
        index: 1,
        program: 'b.exe',
        argv: [],
        cwd: 'C:\\two',
        env: { B: '2' },
        stderr: {},
        deadlineNativeMs: null,
      },
    ],
    stdin: 'pipe',
    output: {},
    limits: {} as never,
    ...overrides,
  };
}

const reserveInput = {
  operationId: 'op',
  workerIncarnation: 'inc',
  stageCount: 2,
  stdinMode: 'pipe' as const,
  dataFrameMax: 262_144,
  socketHighWaterMark: 16_384,
  stageDeadlines: false,
};

function reserveAck(
  overrides: Record<string, unknown> = {},
): Record<string, unknown> {
  return {
    accepted: true,
    operationId: 'op',
    reservationId: 7,
    workerIncarnation: 'inc',
    graph: {
      kind: 'pipeline',
      stages: [
        { index: 0, stdin: 10, stdout: 11, stderr: 12 },
        { index: 1, stdin: 13, stdout: 14, stderr: 15 },
      ],
    },
    streams: { stdin: 10, stdout: 14, stderr: 12 },
    outputCredit: {
      stdout: { producerBufferedBytes: 65_536, maxBatchBytes: 65_536 },
      stderr: [
        { stageIndex: 0, producerBufferedBytes: 65_536, maxBatchBytes: 65_536 },
        { stageIndex: 1, producerBufferedBytes: 65_536, maxBatchBytes: 65_536 },
      ],
    },
    ...overrides,
  };
}

describe('pipeline wire envelopes', () => {
  it('requires exact consumer relay negotiation without changing strict reserve validation', () => {
    expect(validatePipelineReserveAck(reserveAck(), reserveInput).ok).toBe(
      true,
    );
    const consumer = { ...reserveInput, completion: 'consumer' as const };
    for (const version of [undefined, true, 0, 2, '1']) {
      expect(
        validatePipelineReserveAck(
          reserveAck({ pipelineConsumerRelay: version }),
          consumer,
        ),
      ).toMatchObject({ ok: false, error: { code: 'PROTOCOL_VIOLATION' } });
    }
    expect(
      validatePipelineReserveAck(
        reserveAck({ pipelineConsumerRelay: 1 }),
        consumer,
      ).ok,
    ).toBe(true);
    expect(validatePipelineLaunch(config({ completion: 'consumer' })).ok).toBe(
      true,
    );
    expect(
      validatePipelineLaunch({ ...config(), completion: 'unknown' } as never),
    ).toMatchObject({ ok: false, error: { code: 'ARGUMENT_INVALID' } });
  });
  it('derives graph rows and spawn stages without per-stage stdin or raw lines', () => {
    const value = config();
    const launch = validatePipelineLaunch(value);
    if (!launch.ok) throw launch.error;
    expect(launch.value).toEqual(['pipe', 'pipe']);
    expect(pipelineReserveStages(launch.value)).toEqual([
      { index: 0, stdin: 'pipe' },
      { index: 1, stdin: 'pipe' },
    ]);
    expect(pipelineSpawnStages(value, false)).toEqual([
      {
        index: 0,
        executable: 'a.exe',
        argv: ['--x'],
        cwd: 'C:\\one',
        env: { A: '1' },
      },
      {
        index: 1,
        executable: 'b.exe',
        argv: [],
        cwd: 'C:\\two',
        env: { B: '2' },
      },
    ]);
    const closed = validatePipelineLaunch(config({ stdin: 'closed' }));
    if (!closed.ok) throw closed.error;
    expect(closed.value).toEqual(['closed', 'pipe']);
    const file = validatePipelineLaunch(
      config({ stdin: { file: 'C:\\in.txt' } }),
    );
    if (!file.ok) throw file.error;
    expect(file.value[0]).toBe('file');
  });

  it('refuses non-contiguous stages and a bad graph stdin', () => {
    const value = config();
    expect(
      validatePipelineLaunch({
        ...value,
        stages: [{ ...value.stages[0], index: 1 }] as never,
      }),
    ).toMatchObject({ ok: false, error: { code: 'ARGUMENT_INVALID' } });
    expect(
      validatePipelineLaunch({ ...value, stages: [] as never }),
    ).toMatchObject({
      ok: false,
      error: { code: 'ARGUMENT_INVALID' },
    });
    expect(
      validatePipelineLaunch({ ...value, stdin: { file: '' } as never }),
    ).toMatchObject({ ok: false, error: { code: 'ARGUMENT_INVALID' } });
  });

  it('validates the graph matrix, compatibility projection and per-stage credit', () => {
    const validated = validatePipelineReserveAck(reserveAck(), reserveInput);
    if (!validated.ok) throw validated.error;
    expect(validated.value.stages).toEqual([
      { index: 0, stdin: 10, stdout: 11, stderr: 12 },
      { index: 1, stdin: 13, stdout: 14, stderr: 15 },
    ]);
    expect(validated.value.compatibility).toEqual({
      stdin: 10,
      stdout: 14,
      stderr: 12,
    });
    expect(validated.value.credit.stdout).toEqual({
      producerBufferedBytes: 65_536 + 16_384 + 65_536,
      maxBatchBytes: 65_536,
    });
    expect(
      validated.value.credit.stderr.map((item) => item.stageIndex),
    ).toEqual([0, 1]);
  });

  it('rejects duplicate numbers, wrong counts, a bad projection and stray transports', () => {
    const reject = (ack: Record<string, unknown>, input = reserveInput) => {
      expect(validatePipelineReserveAck(ack, input)).toMatchObject({
        ok: false,
        error: { code: 'PROTOCOL_VIOLATION' },
      });
    };
    const duplicate = reserveAck({
      graph: {
        kind: 'pipeline',
        stages: [
          { index: 0, stdin: 10, stdout: 11, stderr: 12 },
          { index: 1, stdin: 13, stdout: 14, stderr: 11 },
        ],
      },
    });
    reject(duplicate);
    reject(
      reserveAck({
        graph: {
          kind: 'pipeline',
          stages: [{ index: 0, stdin: 10, stdout: 11, stderr: 12 }],
        },
        streams: { stdin: 10, stdout: 11, stderr: 12 },
        outputCredit: {
          stdout: { producerBufferedBytes: 1, maxBatchBytes: 1 },
          stderr: [
            { stageIndex: 0, producerBufferedBytes: 1, maxBatchBytes: 1 },
          ],
        },
      }),
    );
    reject(reserveAck({ transport: 'named-pipe' }));
    reject(reserveAck({ streams: { stdin: 10, stdout: 11, stderr: 12 } }));
    reject(
      reserveAck({
        outputCredit: {
          stdout: { producerBufferedBytes: 1, maxBatchBytes: 1 },
          stderr: [
            { stageIndex: 0, producerBufferedBytes: 1, maxBatchBytes: 1 },
          ],
        },
      }),
    );
    const closed = validatePipelineReserveAck(
      reserveAck({
        graph: {
          kind: 'pipeline',
          stages: [
            { index: 0, stdin: null, stdout: 11, stderr: 12 },
            { index: 1, stdin: 13, stdout: 14, stderr: 15 },
          ],
        },
        streams: { stdin: null, stdout: 14, stderr: 12 },
      }),
      { ...reserveInput, stdinMode: 'closed' },
    );
    expect(closed.ok).toBe(true);
    expect(
      validatePipelineReserveAck(reserveAck(), {
        ...reserveInput,
        stdinMode: 'closed',
      }),
    ).toMatchObject({ ok: false });
  });

  it('validates accepted and refused spawn replies with exact contiguous rows', () => {
    const all = parsePipelineSpawnReply(
      {
        accepted: true,
        stages: [
          { index: 0, state: 'launched', error: null },
          { index: 1, state: 'launched', error: null },
        ],
      },
      2,
    );
    expect(all).toMatchObject({ ok: true, value: { accepted: true } });
    if (all.ok) {
      expect(all.value.stages).toEqual([
        { stageIndex: 0, state: 'launched', error: null },
        { stageIndex: 1, state: 'launched', error: null },
      ]);
    }
    const partial = parsePipelineSpawnReply(
      {
        accepted: true,
        stages: [
          { index: 0, state: 'launched', error: null },
          {
            index: 1,
            state: 'failed',
            error: {
              code: 'NATIVE_ERROR',
              phase: 'launch',
              message: 'launch failed',
              retryable: false,
            },
          },
        ],
      },
      2,
    );
    expect(partial).toMatchObject({ ok: true, value: { accepted: true } });
    if (partial.ok) {
      expect(partial.value.stages[1]).toMatchObject({
        stageIndex: 1,
        state: 'failed',
        error: { code: 'NATIVE_ERROR' },
      });
    }
    const refused = parsePipelineSpawnReply(
      {
        accepted: false,
        error: {
          code: 'NATIVE_ERROR',
          phase: 'launch',
          message: 'refused',
          retryable: false,
        },
        stages: [
          { index: 0, state: 'not-launched', error: null },
          { index: 1, state: 'not-launched', error: null },
        ],
      },
      2,
    );
    expect(refused).toMatchObject({
      ok: true,
      value: {
        accepted: false,
        error: { code: 'NATIVE_ERROR', message: 'refused' },
      },
    });
    for (const reply of [
      {
        accepted: true,
        stages: [{ index: 0, state: 'launched', error: null }],
      },
      {
        accepted: true,
        stages: [{ index: 0, state: 'launched', error: null }, null],
      },
      {
        accepted: true,
        stages: [
          { index: 1, state: 'launched', error: null },
          { index: 0, state: 'launched', error: null },
        ],
      },
      {
        accepted: true,
        stages: [
          { index: 0, state: 'launched', error: null },
          { index: 1, state: 'failed', error: null },
        ],
      },
      {
        accepted: false,
        stages: [
          { index: 0, state: 'not-launched', error: null },
          { index: 1, state: 'not-launched', error: null },
        ],
      },
      {
        accepted: false,
        error: { message: 'missing code' },
        stages: [
          { index: 0, state: 'not-launched', error: null },
          { index: 1, state: 'not-launched', error: null },
        ],
      },
    ]) {
      expect(parsePipelineSpawnReply(reply as never, 2)).toMatchObject({
        ok: false,
        error: { code: 'PROTOCOL_VIOLATION' },
      });
    }
  });

  it('normalizes native pipeline diagnostics and refuses invalid phases', () => {
    const nativeFailure = {
      code: 'NATIVE_LAUNCH_FAILED',
      phase: 'launch',
      message: 'stage launch failed',
      retryable: false,
    };
    const partial = parsePipelineSpawnReply(
      {
        accepted: true,
        stages: [
          { index: 0, state: 'failed', error: nativeFailure },
          { index: 1, state: 'not-launched', error: null },
        ],
      },
      2,
    );
    expect(partial.ok).toBe(true);
    if (partial.ok) {
      expect(partial.value.stages[0].error).toEqual({
        code: 'NATIVE_ERROR',
        phase: 'launch',
        message: 'stage launch failed',
        retryable: false,
        nativeCode: 'NATIVE_LAUNCH_FAILED',
      });
    }
    const refused = parsePipelineSpawnReply(
      {
        accepted: false,
        error: nativeFailure,
        stages: [
          { index: 0, state: 'not-launched', error: null },
          { index: 1, state: 'not-launched', error: null },
        ],
      },
      2,
    );
    expect(refused.ok).toBe(true);
    if (refused.ok) {
      expect(refused.value.error).toMatchObject({
        code: 'NATIVE_ERROR',
        nativeCode: 'NATIVE_LAUNCH_FAILED',
      });
    }
    const known = parsePipelineSpawnReply(
      {
        accepted: true,
        stages: [
          {
            index: 0,
            state: 'failed',
            error: {
              code: 'DEADLINE_EXPIRED',
              phase: 'launch',
              message: 'deadline',
              retryable: true,
            },
          },
          { index: 1, state: 'not-launched', error: null },
        ],
      },
      2,
    );
    expect(known.ok).toBe(true);
    if (known.ok) {
      expect(known.value.stages[0].error).toEqual({
        code: 'DEADLINE_EXPIRED',
        phase: 'launch',
        message: 'deadline',
        retryable: true,
      });
    }
    for (const error of [
      { ...nativeFailure, phase: 'explode' },
      { ...nativeFailure, code: 7 },
      { ...nativeFailure, code: '' },
    ]) {
      const reply = {
        accepted: false,
        error,
        stages: [
          { index: 0, state: 'not-launched', error: null },
          { index: 1, state: 'not-launched', error: null },
        ],
      };
      expect(parsePipelineSpawnReply(reply as never, 2)).toMatchObject({
        ok: false,
        error: { code: 'PROTOCOL_VIOLATION' },
      });
    }
    const badRow = parsePipelineSpawnReply(
      {
        accepted: true,
        stages: [
          {
            index: 0,
            state: 'failed',
            error: { ...nativeFailure, phase: 'explode' },
          },
          { index: 1, state: 'not-launched', error: null },
        ],
      },
      2,
    );
    expect(badRow).toMatchObject({
      ok: false,
      error: { code: 'PROTOCOL_VIOLATION' },
    });
  });

  it('parses stage-exit facts and refuses changed duplicates', () => {
    const parsed = parsePipelineStageExit(
      {
        stageIndex: 1,
        exitCode: 3,
        signal: null,
        atNativeMs: 90,
        certainty: 'proved',
        terminated: false,
      },
      2,
    );
    if (!parsed.ok) throw parsed.error;
    expect(parsed.value).toEqual({
      stageIndex: 1,
      exitCode: 3,
      signal: null,
      atNativeMs: 90,
      certainty: 'proved',
      terminated: false,
    });
    expect(sameStageExit(parsed.value, { ...parsed.value })).toBe(true);
    expect(sameStageExit(parsed.value, { ...parsed.value, exitCode: 4 })).toBe(
      false,
    );
    for (const message of [
      {
        stageIndex: 2,
        exitCode: 0,
        signal: null,
        atNativeMs: 1,
        certainty: 'proved',
        terminated: false,
      },
      {
        stageIndex: 0,
        exitCode: 0.5,
        signal: null,
        atNativeMs: 1,
        certainty: 'proved',
        terminated: false,
      },
      {
        stageIndex: 0,
        exitCode: 0,
        signal: null,
        atNativeMs: -1,
        certainty: 'proved',
        terminated: false,
      },
      {
        stageIndex: 0,
        exitCode: 0,
        signal: null,
        atNativeMs: 1,
        certainty: 'maybe',
        terminated: false,
      },
      {
        stageIndex: 0,
        exitCode: 0,
        signal: null,
        atNativeMs: 1,
        certainty: 'proved',
      },
    ]) {
      expect(parsePipelineStageExit(message as never, 2)).toMatchObject({
        ok: false,
      });
    }
  });

  it('delivers the final stage exit only after every launched stage was observed', () => {
    const exits = new Map([
      [
        0,
        {
          stageIndex: 0,
          exitCode: 1,
          signal: null,
          atNativeMs: 10,
          certainty: 'proved' as const,
          terminated: false,
        },
      ],
    ]);
    const launched = new Set([0, 1]);
    expect(
      validatePipelineFinalExit(
        { stagesComplete: true, exitCode: 0, signal: null, atNativeMs: 20 },
        2,
        launched,
        exits,
      ),
    ).toMatchObject({ ok: false });
    const complete = new Map([
      ...exits,
      [
        1,
        {
          stageIndex: 1,
          exitCode: 0,
          signal: null,
          atNativeMs: 20,
          certainty: 'proved' as const,
          terminated: false,
        },
      ],
    ]);
    expect(
      validatePipelineFinalExit(
        { stagesComplete: true, exitCode: 0, signal: null, atNativeMs: 20 },
        2,
        launched,
        complete,
      ),
    ).toEqual({
      ok: true,
      value: {
        exitCode: 0,
        signal: null,
        atNativeMs: 20,
        certainty: 'proved',
      },
    });
    expect(
      validatePipelineFinalExit(
        { stagesComplete: true, exitCode: 0, signal: null, atNativeMs: 21 },
        2,
        launched,
        complete,
      ),
    ).toMatchObject({ ok: false });
    const uncertain: Map<number, PipelineStageExitFact> = new Map(complete);
    uncertain.set(1, {
      stageIndex: 1,
      exitCode: 0,
      signal: null,
      atNativeMs: 20,
      certainty: 'uncertain',
      terminated: false,
    });
    expect(
      validatePipelineFinalExit(
        { stagesComplete: true, exitCode: 0, signal: null, atNativeMs: 20 },
        2,
        launched,
        uncertain,
      ),
    ).toMatchObject({ ok: true, value: { certainty: 'uncertain' } });
    expect(
      validatePipelineFinalExit(
        { stagesComplete: true, exitCode: 7, signal: null, atNativeMs: 20 },
        2,
        launched,
        complete,
      ),
    ).toMatchObject({ ok: false });
    expect(
      validatePipelineFinalExit(
        { exitCode: 0, signal: null, atNativeMs: 20 },
        2,
        launched,
        complete,
      ),
    ).toMatchObject({ ok: false });
  });

  it('serializes feature caps and requires the reserve echo', () => {
    const withCaps = config({
      stages: [
        {
          index: 0,
          program: 'a.exe',
          argv: ['--x'],
          cwd: 'C:\\one',
          env: { A: '1' },
          stderr: {},
          deadlineNativeMs: 5_000,
        },
        {
          index: 1,
          program: 'b.exe',
          argv: [],
          cwd: 'C:\\two',
          env: { B: '2' },
          stderr: {},
          deadlineNativeMs: null,
        },
      ],
    });
    expect(pipelineSpawnStages(withCaps, true)).toEqual([
      {
        index: 0,
        executable: 'a.exe',
        argv: ['--x'],
        cwd: 'C:\\one',
        env: { A: '1' },
        deadlineNativeMs: 5_000,
      },
      {
        index: 1,
        executable: 'b.exe',
        argv: [],
        cwd: 'C:\\two',
        env: { B: '2' },
        deadlineNativeMs: null,
      },
    ]);
    expect(pipelineSpawnStages(withCaps, false)[0]).not.toHaveProperty(
      'deadlineNativeMs',
    );
    expect(
      validatePipelineLaunch(
        config({
          stages: [
            {
              index: 0,
              program: 'a.exe',
              argv: [],
              cwd: 'C:\\one',
              env: {},
              stderr: {},
              deadlineNativeMs: 0,
            },
          ],
        }),
      ),
    ).toMatchObject({ ok: false, error: { code: 'ARGUMENT_INVALID' } });
    expect(
      validatePipelineReserveAck(reserveAck(), {
        ...reserveInput,
        stageDeadlines: true,
      }),
    ).toMatchObject({ ok: false, error: { code: 'PROTOCOL_VIOLATION' } });
    expect(
      validatePipelineReserveAck(reserveAck({ pipelineStageDeadlines: 1 }), {
        ...reserveInput,
        stageDeadlines: true,
      }),
    ).toMatchObject({ ok: true });
    expect(
      validatePipelineReserveAck(
        reserveAck({ pipelineStageDeadlines: 1 }),
        reserveInput,
      ),
    ).toMatchObject({ ok: true });
  });

  it('validates complete tied deadline facts and their duplicates', () => {
    const tied = {
      source: 'stage',
      stageIndices: [0, 1],
      deadlineNativeMs: 5_000,
      atNativeMs: 5_100,
    };
    const caps = [5_000, 5_000];
    const parsed = parsePipelineDeadlineFact(tied, caps);
    expect(parsed).toEqual(tied);
    expect(
      samePipelineDeadlineFact(parsed!, parsePipelineDeadlineFact(tied, caps)!),
    ).toBe(true);
    expect(
      samePipelineDeadlineFact(
        parsed!,
        parsePipelineDeadlineFact({ ...tied, atNativeMs: 5_200 }, caps)!,
      ),
    ).toBe(false);
    for (const value of [
      { ...tied, source: 'graph' },
      { ...tied, stageIndices: [] },
      { ...tied, stageIndices: [1, 0] },
      { ...tied, stageIndices: [0, 0] },
      { ...tied, stageIndices: [2] },
      { ...tied, deadlineNativeMs: 0 },
      { ...tied, atNativeMs: -1 },
      { ...tied, atNativeMs: 4_999 },
      { ...tied, deadlineNativeMs: 5_001 },
      { ...tied, stageIndices: undefined },
    ]) {
      expect(parsePipelineDeadlineFact(value, caps)).toBeNull();
    }
    expect(parsePipelineDeadlineFact(tied, [null, null])).toBeNull();
    expect(parsePipelineDeadlineFact(tied, [4_000, 5_000])).toBeNull();
    // The named index must match its own cap; the complete tie set is not
    // reconstructed from lagged host exit observations.
    expect(
      parsePipelineDeadlineFact({ ...tied, stageIndices: [1] }, caps),
    ).toEqual({ ...tied, stageIndices: [1] });
    expect(
      parsePipelineDeadlineFact(
        {
          source: 'graph',
          stageIndices: [],
          deadlineNativeMs: 5_000,
          atNativeMs: 5_100,
        },
        caps,
      ),
    ).toEqual({
      source: 'graph',
      stageIndices: [],
      deadlineNativeMs: 5_000,
      atNativeMs: 5_100,
    });
  });

  it('validates pipeline extension acknowledgements', () => {
    const expected = {
      operationId: 'op',
      requestedNativeMs: 20_000,
      stageCount: 2,
      stageCaps: [5_000, null],
    };
    expect(
      validatePipelineDeadlineAck(
        {
          operationId: 'op',
          accepted: true,
          nativeDeadlineMs: 20_000,
          effectiveDeadlineNativeMs: 5_000,
          limitingStageIndices: [0],
        },
        expected,
      ),
    ).toMatchObject({
      ok: true,
      value: {
        accepted: true,
        effectiveDeadlineNativeMs: 5_000,
        limitingStageIndices: [0],
      },
    });
    expect(
      validatePipelineDeadlineAck(
        { operationId: 'op', accepted: false, nativeDeadlineMs: 10_000 },
        expected,
      ),
    ).toMatchObject({
      ok: true,
      value: { accepted: false, nativeDeadlineMs: 10_000 },
    });
    // A pipeline refusal carries the effective pair; validate and ignore it.
    expect(
      validatePipelineDeadlineAck(
        {
          operationId: 'op',
          accepted: false,
          nativeDeadlineMs: 10_000,
          effectiveDeadlineNativeMs: 5_000,
          limitingStageIndices: [0],
        },
        expected,
      ),
    ).toMatchObject({
      ok: true,
      value: { accepted: false, nativeDeadlineMs: 10_000 },
    });
    for (const reply of [
      {
        operationId: 'other',
        accepted: true,
        nativeDeadlineMs: 20_000,
        effectiveDeadlineNativeMs: 5_000,
        limitingStageIndices: [0],
      },
      {
        operationId: 'op',
        accepted: true,
        nativeDeadlineMs: 19_000,
        effectiveDeadlineNativeMs: 5_000,
        limitingStageIndices: [0],
      },
      {
        operationId: 'op',
        accepted: true,
        nativeDeadlineMs: 20_000,
        effectiveDeadlineNativeMs: 20_000,
        limitingStageIndices: [0],
      },
      {
        operationId: 'op',
        accepted: true,
        nativeDeadlineMs: 20_000,
        effectiveDeadlineNativeMs: 5_000,
        limitingStageIndices: [1, 0],
      },
      {
        operationId: 'op',
        accepted: true,
        nativeDeadlineMs: 20_000,
        effectiveDeadlineNativeMs: 5_000,
        limitingStageIndices: [2],
      },
      {
        operationId: 'op',
        accepted: true,
        nativeDeadlineMs: 20_000,
      },
      {
        operationId: 'op',
        accepted: true,
        nativeDeadlineMs: 20_000,
        effectiveDeadlineNativeMs: 25_000,
        limitingStageIndices: [0],
      },
      {
        operationId: 'op',
        accepted: true,
        nativeDeadlineMs: 20_000,
        effectiveDeadlineNativeMs: 4_000,
        limitingStageIndices: [0],
      },
      {
        operationId: 'op',
        accepted: true,
        nativeDeadlineMs: 20_000,
        effectiveDeadlineNativeMs: 5_000,
        limitingStageIndices: [1],
      },
      {
        operationId: 'op',
        accepted: false,
        nativeDeadlineMs: 10_000,
        effectiveDeadlineNativeMs: -1,
        limitingStageIndices: [77],
      },
      {
        operationId: 'op',
        accepted: false,
        nativeDeadlineMs: 10_000,
        effectiveDeadlineNativeMs: 5_000,
      },
      {
        operationId: 'op',
        accepted: false,
        nativeDeadlineMs: 10_000,
        effectiveDeadlineNativeMs: 5_000,
        limitingStageIndices: [1],
      },
    ]) {
      expect(validatePipelineDeadlineAck(reply, expected)).toMatchObject({
        ok: false,
        error: { code: 'PROTOCOL_VIOLATION' },
      });
    }
  });
});
