/**
 * @license
 * SPDX-License-Identifier: Apache-2.0
 */

import { resolve } from 'node:path';

import { describe, expect, it } from 'vitest';

import { createDefaultLimits } from './limits.js';
import { planLinearPipeline } from './pipeline-plan.js';
import type { PipelinePlanInput, PipelinePlanSpec } from './pipeline-plan.js';
import type { Owner } from './types.js';

const owner: Owner = {
  hostId: 'host',
  brokerInstance: 'broker',
  sessionId: 'session',
  generation: 1,
};
const requestId = `r1.1700000000000.${'c'.repeat(32)}`;
const limits = createDefaultLimits();
const captureCwd = resolve('/captured/session');

function pipeline(overrides: Record<string, unknown> = {}): PipelinePlanSpec {
  return {
    kind: 'pipeline',
    stages: [{ program: 'node' }],
    stdin: 'closed',
    completion: 'strict',
    ...overrides,
  } as unknown as PipelinePlanSpec;
}

function input(
  spec: PipelinePlanSpec,
  overrides: Partial<PipelinePlanInput> = {},
): PipelinePlanInput {
  return {
    owner,
    requestId,
    configVersion: 3,
    captureCwd,
    captureEnv: { PATH: '/usr/bin', KEEP: 'yes', DROP: 'stale' },
    spec,
    limits,
    platform: 'linux',
    ...overrides,
  };
}

function ok(value: ReturnType<typeof planLinearPipeline>) {
  if (!value.ok) throw value.error;
  return value.value;
}

describe('linear byte pipeline planning', () => {
  it('plans one stage with exact demand and canonical defaults', () => {
    const plan = ok(planLinearPipeline(input(pipeline())));
    expect(plan.stages).toHaveLength(1);
    expect(plan.stages[0]).toMatchObject({
      index: 0,
      program: 'node',
      argv: [],
      cwd: captureCwd,
      stdin: 'closed',
      stdoutExposed: true,
      stderr: { capture: 'auto' },
      lifetime: 'session',
      deadlineMs: limits.operations.deadlineDefaultMs,
    });
    expect(plan.stages[0]?.stderrPolicy.capture).toBe('auto');
    expect(plan.stages[0]?.stdoutPolicy.capture).toBe('auto');
    expect(plan.stdin).toBe('closed');
    expect(plan.demand).toEqual({
      processes: 1,
      streams: 2,
      ptys: 0,
      edges: 0,
      inputFiles: 0,
    });
    expect(plan.executables).toEqual([
      {
        stageIndex: 0,
        program: 'node',
        cwd: captureCwd,
        env: { PATH: '/usr/bin', KEEP: 'yes', DROP: 'stale' },
        argv: [],
      },
    ]);
  });

  it('publishes stable stage identities and the linear edge wiring', () => {
    const plan = ok(
      planLinearPipeline(
        input(
          pipeline({
            stages: [
              { program: 'a', args: ['--one'] },
              { program: 'b' },
              { program: 'c', args: ['x', 'y'] },
            ],
          }),
        ),
      ),
    );
    expect(plan.stages.map((stage) => stage.index)).toEqual([0, 1, 2]);
    expect(plan.stages.map((stage) => stage.stdin)).toEqual([
      'closed',
      'pipe',
      'pipe',
    ]);
    expect(plan.stages.map((stage) => stage.stdoutExposed)).toEqual([
      false,
      false,
      true,
    ]);
    expect(plan.stages[0]?.stdout).toEqual({ capture: 'discard' });
    expect(plan.stages[1]?.stdoutPolicy.capture).toBe('discard');
    expect(plan.stages[2]?.stdoutPolicy.capture).toBe('auto');
    expect(plan.demand).toEqual({
      processes: 3,
      streams: 8,
      ptys: 0,
      edges: 2,
      inputFiles: 0,
    });
    expect(plan.stages[2]?.argv).toEqual(['x', 'y']);
  });

  it('counts a graph-level pipe once, ahead of the linear edges', () => {
    const plan = ok(
      planLinearPipeline(
        input(
          pipeline({
            stdin: 'pipe',
            stages: [{ program: 'a' }, { program: 'b' }],
          }),
        ),
      ),
    );
    expect(plan.stdin).toBe('pipe');
    expect(plan.stages[0]?.stdin).toBe('pipe');
    expect(plan.demand.streams).toBe(6);
    expect(plan.demand.inputFiles).toBe(0);
  });

  it('resolves a relative graph stdin file against the first stage cwd', () => {
    const plan = ok(
      planLinearPipeline(
        input(
          pipeline({
            stdin: { file: 'input.txt' },
            stages: [{ program: 'a', cwd: 'work' }, { program: 'b' }],
          }),
        ),
      ),
    );
    expect(plan.stdin).toEqual({
      file: resolve(captureCwd, 'work', 'input.txt'),
    });
    expect(plan.stages.map((stage) => stage.stdin)).toEqual([
      { file: resolve(captureCwd, 'work', 'input.txt') },
      'pipe',
    ]);
    expect(plan.demand).toEqual({
      processes: 2,
      streams: 5,
      ptys: 0,
      edges: 1,
      inputFiles: 1,
    });
  });

  it('inherits the captured cwd and environment per stage', () => {
    const plan = ok(
      planLinearPipeline(
        input(
          pipeline({
            stages: [
              {
                program: 'a',
                cwd: 'one',
                env: { KEEP: 'stage', DROP: null, ADDED: 'new' },
              },
              { program: 'b', cwd: '/absolute/two', env: {} },
            ],
          }),
        ),
      ),
    );
    expect(plan.stages[0]?.cwd).toBe(resolve(captureCwd, 'one'));
    expect(plan.stages[0]?.env).toEqual({
      PATH: '/usr/bin',
      KEEP: 'stage',
      ADDED: 'new',
    });
    expect(plan.stages[1]?.cwd).toBe(resolve('/absolute/two'));
    expect(plan.stages[1]?.env).toEqual({
      PATH: '/usr/bin',
      KEEP: 'yes',
      DROP: 'stale',
    });
    expect(plan.executables.map((item) => item.cwd)).toEqual([
      resolve(captureCwd, 'one'),
      resolve('/absolute/two'),
    ]);
  });

  it('deletes inherited environment keys case-insensitively on win32', () => {
    const plan = ok(
      planLinearPipeline(
        input(pipeline(), {
          platform: 'win32',
          captureEnv: { Path: 'C:\\bin', Keep: 'yes' },
          spec: pipeline({ stages: [{ program: 'a', env: { PATH: null } }] }),
        }),
      ),
    );
    expect(plan.stages[0]?.env).toEqual({ Keep: 'yes' });
  });

  it('refuses a stage-level stdin, including an explicit undefined', () => {
    for (const stdin of ['pipe', 'closed', { file: 'x' }, undefined]) {
      const result = planLinearPipeline(
        input(
          pipeline({
            stages: [{ program: 'a', stdin }, { program: 'b' }],
          }),
        ),
      );
      expect(result.ok).toBe(false);
      if (!result.ok) {
        expect(result.error.code).toBe('ARGUMENT_INVALID');
        expect(result.error.message).toContain(
          'stage 0 must not declare stdin',
        );
      }
    }
  });

  it('refuses a terminal stage before any effect', () => {
    const terminal = planLinearPipeline(
      input(pipeline({ stages: [{ program: 'a', mode: 'terminal' }] })),
    );
    expect(terminal.ok).toBe(false);
    if (!terminal.ok) {
      expect(terminal.error.code).toBe('ARGUMENT_INVALID');
      expect(terminal.error.message).toContain('byte mode');
    }
    const geometry = planLinearPipeline(
      input(
        pipeline({
          stages: [{ program: 'a', terminal: { cols: 80, rows: 24 } }],
        }),
      ),
    );
    expect(geometry.ok).toBe(false);
    if (!geometry.ok) {
      expect(geometry.error.code).toBe('CAPABILITY_UNAVAILABLE');
      expect(geometry.error.capability).toBe('io.terminal');
    }
  });

  it('refuses an undeclared stage output shape', () => {
    const cases: unknown[] = [
      { capture: 'artifact' },
      { captureStderr: 'auto' },
      { teeStderr: [{ sink: 'pipe', path: 'x' }] },
      { teeStderr: [{ sink: 'file', path: 'x', lossy: true }] },
      { teeStderr: [{ sink: 'file', path: '' }] },
      { teeStderr: 'x.log' },
    ];
    for (const output of cases) {
      const result = planLinearPipeline(
        input(pipeline({ stages: [{ program: 'a', output }] })),
      );
      expect(result.ok).toBe(false);
      if (!result.ok) {
        expect(result.error.code).toBe('ARGUMENT_INVALID');
        expect(result.error.phase).toBe('admission');
      }
    }
  });

  it('maps the declared stderr capture and tee into a canonical policy', () => {
    const plan = ok(
      planLinearPipeline(
        input(
          pipeline({
            stages: [
              {
                program: 'p',
                output: {
                  captureStderr: 'artifact',
                  teeStderr: [
                    { sink: 'file', path: 'err.log' },
                    { sink: 'file', path: 'copy.log', overwrite: true },
                  ],
                },
              },
              {
                program: 'c',
                output: { captureStderr: 'preview' },
              },
            ],
          }),
        ),
      ),
    );
    expect(plan.stages[0]?.stderr).toEqual({
      capture: 'artifact',
      tee: [
        { sink: 'file', path: resolve(captureCwd, 'err.log') },
        {
          sink: 'file',
          path: resolve(captureCwd, 'copy.log'),
          overwrite: true,
        },
      ],
    });
    expect(plan.stages[0]?.stderrPolicy).toMatchObject({
      capture: 'artifact',
      tee: [
        { sink: 'file', path: resolve(captureCwd, 'err.log') },
        {
          sink: 'file',
          path: resolve(captureCwd, 'copy.log'),
          overwrite: true,
        },
      ],
    });
    expect(plan.stages[1]?.stderrPolicy.capture).toBe('preview');
    expect(plan.stages[1]?.stdout).toEqual({});
    expect(plan.stages[1]?.stdoutPolicy.capture).toBe('auto');
  });

  it('bounds the stage count with the configured pipeline limit', () => {
    const none = planLinearPipeline(input(pipeline({ stages: [] })));
    expect(none.ok).toBe(false);
    if (!none.ok) {
      expect(none.error.dimension).toBe('processes.pipelineStages');
    }
    const tooMany = planLinearPipeline(
      input(
        pipeline({
          stages: Array.from(
            { length: limits.processes.pipelineStages + 1 },
            (_, index) => ({ program: `p${index}` }),
          ),
        }),
      ),
    );
    expect(tooMany.ok).toBe(false);
    if (!tooMany.ok) {
      expect(tooMany.error.dimension).toBe('processes.pipelineStages');
    }
    const maximum = planLinearPipeline(
      input(
        pipeline({
          stages: Array.from(
            { length: limits.processes.pipelineStages },
            (_, index) => ({ program: `p${index}` }),
          ),
        }),
      ),
    );
    expect(maximum.ok).toBe(true);
    if (maximum.ok) {
      expect(maximum.value.demand.processes).toBe(
        limits.processes.pipelineStages,
      );
    }
  });

  it('refuses a missing stdin, an unknown member and a bad completion', () => {
    const missing = planLinearPipeline(input(pipeline({ stdin: undefined })));
    expect(missing.ok).toBe(false);
    if (!missing.ok) expect(missing.error.dimension).toBe('stdin');

    const graphExtra = planLinearPipeline(input(pipeline({ retries: 1 })));
    expect(graphExtra.ok).toBe(false);
    if (!graphExtra.ok) expect(graphExtra.error.message).toContain('retries');

    const stageExtra = planLinearPipeline(
      input(pipeline({ stages: [{ program: 'a', retries: 1 }] })),
    );
    expect(stageExtra.ok).toBe(false);
    if (!stageExtra.ok) expect(stageExtra.error.message).toContain('retries');

    const completion = planLinearPipeline(
      input(pipeline({ completion: 'fast' })),
    );
    expect(completion.ok).toBe(false);
    if (!completion.ok) expect(completion.error.dimension).toBe('completion');
  });

  it('keeps stage time and lifetime inside the pipeline lifetime', () => {
    const narrower = ok(
      planLinearPipeline(
        input(
          pipeline({
            deadlineMs: 5_000,
            stages: [{ program: 'a', deadlineMs: 2_000 }, { program: 'b' }],
          }),
        ),
      ),
    );
    expect(narrower.deadlineMs).toBe(5_000);
    expect(narrower.stages.map((stage) => stage.deadlineMs)).toEqual([
      2_000, 5_000,
    ]);

    const wider = planLinearPipeline(
      input(
        pipeline({
          deadlineMs: 5_000,
          stages: [{ program: 'a', deadlineMs: 6_000 }],
        }),
      ),
    );
    expect(wider.ok).toBe(false);
    if (!wider.ok) expect(wider.error.dimension).toBe('deadlineMs');

    const wrongLifetime = planLinearPipeline(
      input(
        pipeline({
          stages: [{ program: 'a', lifetime: 'cell' }],
        }),
      ),
    );
    expect(wrongLifetime.ok).toBe(false);
    if (!wrongLifetime.ok) {
      expect(wrongLifetime.error.dimension).toBe('lifetime');
    }

    const cellWithoutBinding = planLinearPipeline(
      input(pipeline({ lifetime: 'cell' })),
    );
    expect(cellWithoutBinding.ok).toBe(false);
    if (!cellWithoutBinding.ok) {
      expect(cellWithoutBinding.error.code).toBe('CAPABILITY_UNAVAILABLE');
    }

    const cellWithBinding = ok(
      planLinearPipeline(
        input(pipeline({ lifetime: 'cell' }), { cellBinding: true }),
      ),
    );
    expect(cellWithBinding.lifetime).toBe('cell');
    expect(cellWithBinding.stages[0]?.lifetime).toBe('cell');
  });

  it('distinguishes an omitted local deadline from an explicit one', () => {
    const stages: Array<{ program: string; deadlineMs?: number }> = [
      { program: 'a' },
      { program: 'b', deadlineMs: 5_000 },
      { program: 'c', deadlineMs: 2_000 },
      { program: 'd', deadlineMs: undefined },
    ];
    const plan = ok(
      planLinearPipeline(input(pipeline({ deadlineMs: 5_000, stages }))),
    );
    expect(plan.stages.map((stage) => stage.localDeadlineMs)).toEqual([
      null,
      5_000,
      2_000,
      null,
    ]);
    expect(plan.stages.map((stage) => stage.deadlineMs)).toEqual([
      5_000, 5_000, 2_000, 5_000,
    ]);

    stages[0]!.deadlineMs = 2_000;
    stages[1]!.deadlineMs = 3_000;
    stages[2]!.deadlineMs = 1_000;
    stages[3]!.deadlineMs = 1_000;

    expect(plan.stages.map((stage) => stage.localDeadlineMs)).toEqual([
      null,
      5_000,
      2_000,
      null,
    ]);
    expect(plan.stages.map((stage) => stage.deadlineMs)).toEqual([
      5_000, 5_000, 2_000, 5_000,
    ]);
    expect(plan.stages.every((stage) => Object.isFrozen(stage))).toBe(true);
  });

  it('carries unresolved executable requirements without resolving them', () => {
    const plan = ok(
      planLinearPipeline(
        input(
          pipeline({
            stages: [
              { program: 'definitely-not-installed-xyz', args: ['--flag'] },
              { program: 'also-missing' },
            ],
          }),
        ),
      ),
    );
    expect(plan.executables).toEqual([
      {
        stageIndex: 0,
        program: 'definitely-not-installed-xyz',
        cwd: captureCwd,
        env: { PATH: '/usr/bin', KEEP: 'yes', DROP: 'stale' },
        argv: ['--flag'],
      },
      {
        stageIndex: 1,
        program: 'also-missing',
        cwd: captureCwd,
        env: { PATH: '/usr/bin', KEEP: 'yes', DROP: 'stale' },
        argv: [],
      },
    ]);
    expect(plan.demand.processes).toBe(2);
  });

  it('never reads process.env and copies the graph output', () => {
    const spec = pipeline({ output: { capture: 'artifact' } });
    const plan = ok(planLinearPipeline(input(spec, { captureEnv: {} })));
    expect(plan.stages[0]?.env).toEqual({});
    expect(plan.stages[0]?.stdout).toEqual({ capture: 'artifact' });
    expect(plan.stages[0]?.stdoutPolicy.capture).toBe('artifact');
    (spec.output as { capture: 'artifact' | 'discard' }).capture = 'discard';
    expect(plan.stages[0]?.stdout).toEqual({ capture: 'artifact' });
    expect(Object.isFrozen(plan.stages[0]?.stdout)).toBe(true);
    expect(Object.isFrozen(plan.stages[0]?.stderr)).toBe(true);
  });

  it('resolves every tee path against its own stage captured cwd', () => {
    const plan = ok(
      planLinearPipeline(
        input(
          pipeline({
            output: {
              capture: 'artifact',
              tee: [
                { sink: 'file', path: 'out.log' },
                { sink: 'file', path: resolve('/abs/out.log') },
              ],
            },
            stages: [
              {
                program: 'a',
                cwd: 'one',
                output: {
                  captureStderr: 'artifact',
                  teeStderr: [{ sink: 'file', path: 'err0.log' }],
                },
              },
              {
                program: 'b',
                cwd: 'two',
                output: { teeStderr: [{ sink: 'file', path: 'err1.log' }] },
              },
            ],
          }),
        ),
      ),
    );
    expect(plan.stages[0]?.stderr.tee?.[0]?.path).toBe(
      resolve(captureCwd, 'one', 'err0.log'),
    );
    expect(plan.stages[0]?.stdout.tee).toBeUndefined();
    expect(plan.stages[1]?.stderr.tee?.[0]?.path).toBe(
      resolve(captureCwd, 'two', 'err1.log'),
    );
    expect(plan.stages[1]?.stdout.tee?.[0]?.path).toBe(
      resolve(captureCwd, 'two', 'out.log'),
    );
    expect(plan.stages[1]?.stdout.tee?.[1]?.path).toBe(resolve('/abs/out.log'));
    expect(plan.stages[1]?.stdoutPolicy.tee[0]?.path).toBe(
      resolve(captureCwd, 'two', 'out.log'),
    );
  });

  it('keeps a finished plan independent of later caller mutation', () => {
    const graphOutput = {
      capture: 'artifact' as const,
      tee: [{ sink: 'file' as const, path: 'out.log' }],
    };
    const stageOutput = {
      captureStderr: 'artifact' as const,
      teeStderr: [{ sink: 'file' as const, path: 'e.log' }],
    };
    const stageSpec = {
      program: 'a',
      cwd: 'one',
      env: { A: '1' },
      output: stageOutput,
    };
    const spec = pipeline({ output: graphOutput, stages: [stageSpec] });
    const mutableOwner = { ...owner };
    const captureEnv: Record<string, string> = { PATH: '/usr/bin' };
    const plan = ok(
      planLinearPipeline(input(spec, { owner: mutableOwner, captureEnv })),
    );
    const snapshot = JSON.parse(JSON.stringify(plan)) as unknown;

    mutableOwner.sessionId = 'mutated-session';
    captureEnv['PATH'] = '/mutated';
    graphOutput.tee[0]!.path = 'mutated-out.log';
    stageOutput.teeStderr[0]!.path = 'mutated-err.log';
    stageSpec.env.A = 'mutated';
    (stageSpec.env as Record<string, string>)['PATH'] = '/mutated';

    expect(plan as unknown).toEqual(snapshot);
    expect(plan.owner.sessionId).toBe(owner.sessionId);
    expect(plan.stages[0]?.env).toEqual({ PATH: '/usr/bin', A: '1' });
    expect(plan.stages[0]?.stderr.tee?.[0]?.path).toBe(
      resolve(captureCwd, 'one', 'e.log'),
    );
    expect(plan.stages[0]?.stdout.tee?.[0]?.path).toBe(
      resolve(captureCwd, 'one', 'out.log'),
    );
    expect(Object.isFrozen(plan.owner)).toBe(true);
    expect(Object.isFrozen(plan.stages[0]?.stdout)).toBe(true);
    expect(Object.isFrozen(plan.stages[0]?.stdout.tee)).toBe(true);
    expect(Object.isFrozen(plan.stages[0]?.stdout.tee?.[0])).toBe(true);
    expect(Object.isFrozen(plan.stages[0]?.stdoutPolicy)).toBe(true);
    expect(Object.isFrozen(plan.stages[0]?.stdoutPolicy.tee)).toBe(true);
    expect(Object.isFrozen(plan.stages[0]?.stdoutPolicy.tee[0])).toBe(true);
    expect(Object.isFrozen(plan.stages[0]?.stderr.tee)).toBe(true);
  });

  it('is deterministic and frozen', () => {
    const spec = pipeline({
      stages: [{ program: 'a', args: ['1'] }, { program: 'b' }],
      stdin: 'pipe',
    });
    const first = ok(planLinearPipeline(input(spec)));
    const second = ok(planLinearPipeline(input(spec)));
    expect(first).toEqual(second);
    expect(Object.isFrozen(first)).toBe(true);
    expect(Object.isFrozen(first.stages)).toBe(true);
    expect(Object.isFrozen(first.stages[0])).toBe(true);
    expect(Object.isFrozen(first.stages[0]?.argv)).toBe(true);
    expect(Object.isFrozen(first.executables)).toBe(true);
  });
});
