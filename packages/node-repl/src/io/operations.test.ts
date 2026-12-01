import { resolve } from 'node:path';

import { describe, expect, it } from 'vitest';

import { createDefaultLimits } from './limits.js';
import type {
  EndpointDescriptor,
  IoSpec,
  OperationStatus,
  Owner,
  SpawnSpec,
} from './types.js';
import {
  ARGV_MAX_ELEMENTS,
  pageInventory,
  normalizeSpawn,
  planDeadlineExtension,
  projectOperationDescriptor,
  projectOperationRef,
  projectOperationStatus,
  projectResolvedPlan,
} from './operations.js';
import type { OperationStatusFacts } from './operations.js';

const limits = createDefaultLimits();
const owner: Owner = {
  hostId: 'host',
  brokerInstance: 'broker',
  sessionId: 'session',
  generation: 1,
};
const requestId = `r1.1700000000000.${'a'.repeat(32)}`;
const captureCwd = process.cwd();

function spawn(overrides: Partial<SpawnSpec> = {}): IoSpec {
  return { kind: 'spawn', program: 'node', mode: 'bytes', ...overrides };
}

function normalize(
  spec: IoSpec,
  options: {
    platform?: NodeJS.Platform;
    requestId?: string;
    captureCwd?: string;
    cellBinding?: boolean;
  } = {},
) {
  return normalizeSpawn({
    owner,
    requestId: options.requestId ?? requestId,
    configVersion: 3,
    captureCwd: options.captureCwd ?? captureCwd,
    spec,
    limits,
    ...(options.cellBinding === undefined
      ? {}
      : { cellBinding: options.cellBinding }),
    platform: options.platform ?? 'linux',
  });
}

describe('spawn normalization', () => {
  it('captures tee paths against the operation cwd and detaches caller mutations', () => {
    const tee: NonNullable<SpawnSpec['output']>['tee'] = [
      { sink: 'file', path: 'relative-output.txt' },
    ];
    const result = normalize(
      spawn({ cwd: 'child-dir', output: { capture: 'preview', tee } }),
    );
    if (!result.ok) throw result.error;
    const expected = resolve(captureCwd, 'child-dir', 'relative-output.txt');
    expect(result.value.output.tee?.[0].path).toBe(expected);
    expect(result.value.capturePolicy.tee[0].path).toBe(expected);
    tee[0].path = 'changed.txt';
    tee.push({ sink: 'file', path: 'other.txt' });
    expect(result.value.output.tee).toHaveLength(1);
    expect(result.value.output.tee?.[0].path).toBe(expected);
    expect(result.value.capturePolicy.tee[0].path).toBe(expected);
    expect(Object.isFrozen(result.value.output.tee?.[0])).toBe(true);
  });

  it('preserves the executable and argument boundaries and captures once', () => {
    const result = normalize(
      spawn({
        program: 'node',
        args: ['-e', 'console.log(1)', 'a b'],
        cwd: 'sub',
        env: { A: '1' },
      }),
    );
    expect(result.ok).toBe(true);
    if (!result.ok) {
      return;
    }
    expect(result.value.program).toBe('node');
    expect(result.value.argv).toEqual(['-e', 'console.log(1)', 'a b']);
    expect(result.value.cwd).toBe(resolve(captureCwd, 'sub'));
    expect(result.value.env).toEqual({ A: '1' });
    expect(result.value.stdin).toBe('closed');
    expect(result.value.lifetime).toBe('session');
    expect(result.value.deadlineMs).toBe(limits.operations.deadlineDefaultMs);
    expect(result.value.capturePolicy.capture).toBe('auto');
    expect(Object.isFrozen(result.value.argv)).toBe(true);
    expect(Object.isFrozen(result.value.env)).toBe(true);
  });

  it('merges the captured baseline into a complete frozen environment', () => {
    const baseline = { PATH: '/usr/bin', OLD: 'stale', KEEP: 'yes' };
    const merged = normalizeSpawn({
      owner,
      requestId,
      configVersion: 1,
      captureCwd,
      captureEnv: baseline,
      spec: spawn({ env: { OLD: null, NEW: 'fresh' } }),
      limits,
      platform: 'linux',
    });
    expect(merged.ok).toBe(true);
    if (merged.ok) {
      expect(merged.value.env).toEqual({
        PATH: '/usr/bin',
        KEEP: 'yes',
        NEW: 'fresh',
      });
      expect(Object.isFrozen(merged.value.env)).toBe(true);
    }
  });

  it('deletes a Windows baseline key case-insensitively', () => {
    const merged = normalizeSpawn({
      owner,
      requestId,
      configVersion: 1,
      captureCwd,
      captureEnv: { Path: 'C:\\bin', Keep: 'yes' },
      spec: spawn({ env: { PATH: null } }),
      limits,
      platform: 'win32',
    });
    expect(merged.ok).toBe(true);
    if (merged.ok) {
      expect(merged.value.env).toEqual({ Keep: 'yes' });
    }
  });

  it('rejects NUL in a program, argument, environment key or value', () => {
    expect(normalize(spawn({ program: 'no\0de' })).ok).toBe(false);
    expect(normalize(spawn({ args: ['a\0b'] })).ok).toBe(false);
    expect(normalize(spawn({ env: { 'A\0': '1' } })).ok).toBe(false);
    expect(normalize(spawn({ env: { A: '1\0' } })).ok).toBe(false);
    const result = normalize(spawn({ program: 'no\0de' }));
    if (!result.ok) {
      expect(result.error.code).toBe('ARGUMENT_NUL');
    }
  });

  it('bounds the argument count and the platform command line', () => {
    const tooMany = normalize(
      spawn({ args: new Array(ARGV_MAX_ELEMENTS + 1).fill('x') }),
    );
    expect(tooMany.ok).toBe(false);
    if (!tooMany.ok) {
      expect(tooMany.error.code).toBe('ARGUMENT_TOO_LONG');
    }
    const longLine = new Array(400).fill('x'.repeat(200));
    const windows = normalize(spawn({ args: longLine }), { platform: 'win32' });
    expect(windows.ok).toBe(false);
    if (!windows.ok) {
      expect(windows.error.code).toBe('ARGUMENT_TOO_LONG');
      expect(windows.error.dimension).toBe('ARGUMENT_TOO_LONG');
    }
    expect(normalize(spawn({ args: longLine }), { platform: 'linux' }).ok).toBe(
      true,
    );
  });

  it('requires the command-file adapter for .cmd and .bat targets', () => {
    for (const program of ['run.cmd', 'RUN.BAT', 'C:\\tools\\x.CMD']) {
      const result = normalize(spawn({ program }));
      expect(result.ok).toBe(false);
      if (!result.ok) {
        expect(result.error.code).toBe('CMD_ADAPTER_REQUIRED');
      }
    }
  });

  it('normalizes terminal defaults, rejects malformed geometry and refuses geometry in bytes mode', () => {
    const terminal = normalize(spawn({ mode: 'terminal' }));
    expect(terminal).toMatchObject({
      ok: true,
      value: { stdin: 'pipe', terminal: { cols: 80, rows: 24 } },
    });
    expect(
      normalize(
        spawn({ mode: 'terminal', terminal: { cols: 1001, rows: 24 } }),
      ),
    ).toMatchObject({ ok: false, error: { code: 'ARGUMENT_INVALID' } });
    const geometry = normalize(spawn({ terminal: { cols: 80, rows: 24 } }));
    expect(geometry.ok).toBe(false);
    if (!geometry.ok) {
      expect(geometry.error.capability).toBe('io.terminal');
    }
  });

  it('refuses cell lifetime without a real cell binding', () => {
    const result = normalize(spawn({ lifetime: 'cell' }));
    expect(result.ok).toBe(false);
    if (!result.ok) {
      expect(result.error.code).toBe('CAPABILITY_UNAVAILABLE');
    }
    const bound = normalize(spawn({ lifetime: 'cell' }), { cellBinding: true });
    expect(bound.ok).toBe(true);
    if (bound.ok) {
      expect(bound.value.lifetime).toBe('cell');
    }
  });

  it('returns request-specific capability errors for other kinds', () => {
    const cases: Array<[IoSpec, string]> = [
      [
        { kind: 'pipeline', stages: [], stdin: 'closed', completion: 'strict' },
        'io.process.pipeline',
      ],
      [
        { kind: 'shell', engine: 'bash', script: 'x', mode: 'script' },
        'io.shell',
      ],
      [{ kind: 'copy', source: { path: 'a' }, sink: { path: 'b' } }, 'io.copy'],
      [{ kind: 'cmd-file', path: 'x.cmd' }, 'io.process.spawn'],
    ];
    for (const [spec, capability] of cases) {
      const result = normalize(spec);
      expect(result.ok).toBe(false);
      if (!result.ok) {
        expect(result.error.code).toBe('CAPABILITY_UNAVAILABLE');
        expect(result.error.capability).toBe(capability);
      }
    }
  });

  it('treats environment keys as case-insensitive only on Windows', () => {
    const duplicate = { Path: 'a', PATH: 'b' };
    const windows = normalize(spawn({ env: duplicate }), { platform: 'win32' });
    expect(windows.ok).toBe(false);
    if (!windows.ok) {
      expect(windows.error.code).toBe('ENVIRONMENT_INVALID');
    }
    expect(normalize(spawn({ env: duplicate }), { platform: 'linux' }).ok).toBe(
      true,
    );
    const bad = normalize(spawn({ env: { 'A=B': 'x' } }), {
      platform: 'linux',
    });
    expect(bad.ok).toBe(false);
    if (!bad.ok) {
      expect(bad.error.code).toBe('ENVIRONMENT_INVALID');
    }
  });

  it('validates stdin modes and files', () => {
    expect(normalize(spawn({ stdin: 'pipe' })).ok).toBe(true);
    const file = normalize(spawn({ stdin: { file: '/tmp/input' } }));
    expect(file.ok).toBe(true);
    if (file.ok) {
      expect(file.value.stdin).toEqual({ file: '/tmp/input' });
    }
    const relative = normalize(
      spawn({ stdin: { file: 'input.txt' }, cwd: 'sub' }),
    );
    expect(relative.ok).toBe(true);
    if (relative.ok) {
      expect(relative.value.stdin).toEqual({
        file: resolve(captureCwd, 'sub', 'input.txt'),
      });
    }
    expect(normalize(spawn({ stdin: { file: '' } })).ok).toBe(false);
    expect(normalize(spawn({ stdin: {} as unknown as 'closed' })).ok).toBe(
      false,
    );
  });

  it('validates the output policy and the deadline', () => {
    expect(normalize(spawn({ output: { previewBytes: 0 } })).ok).toBe(false);
    expect(
      normalize(
        spawn({ output: { previewBytes: limits.bytes.previewPerStream + 1 } }),
      ).ok,
    ).toBe(false);
    expect(normalize(spawn({ deadlineMs: 0 })).ok).toBe(false);
    expect(normalize(spawn({ deadlineMs: 1.5 })).ok).toBe(false);
    const long = normalize(spawn({ deadlineMs: 900_000 }));
    expect(long.ok).toBe(true);
    if (long.ok) {
      expect(long.value.deadlineMs).toBe(900_000);
    }
  });

  it('rejects a request ID that is not canonical', () => {
    const result = normalize(spawn(), { requestId: 'not-a-request' });
    expect(result.ok).toBe(false);
    if (!result.ok) {
      expect(result.error.code).toBe('ARGUMENT_INVALID');
    }
  });
});

describe('deadline extension planning', () => {
  const base = {
    admissionAt: 1_000,
    requestedTotalMs: 5_000,
    now: 2_000,
    terminal: null,
    committing: false,
  };

  it('extends total time from admission', () => {
    const result = planDeadlineExtension(base);
    expect(result.ok).toBe(true);
    if (result.ok) {
      expect(result.value.deadlineAt).toBe(6_000);
    }
  });

  it('refuses a terminal, committing or elapsed extension', () => {
    for (const input of [
      { ...base, terminal: 'succeeded' as const },
      { ...base, committing: true },
      { ...base, requestedTotalMs: 500 },
    ]) {
      const result = planDeadlineExtension(input);
      expect(result.ok).toBe(false);
      if (!result.ok) {
        expect(result.error.code).toBe('DEADLINE_EXTENSION_REFUSED');
      }
    }
  });

  it('refuses a non-exact total', () => {
    const result = planDeadlineExtension({ ...base, requestedTotalMs: 1.5 });
    expect(result.ok).toBe(false);
    if (!result.ok) {
      expect(result.error.code).toBe('ARGUMENT_INVALID');
    }
  });
});

describe('operation record projection', () => {
  const facts: OperationStatusFacts = {
    version: 7,
    owner,
    workerIncarnation: 'incarnation',
    operationId: 'op',
    requestId,
    lifetime: 'session',
    state: 'draining',
    terminal: 'succeeded',
    terminalCause: {
      kind: 'exited',
      exitCode: 0,
      signal: null,
      coreDump: false,
    },
    secondaryErrors: [],
    cleanup: { scope: 'job', complete: true, certainty: 'proved' },
    outputComplete: true,
    streams: [
      {
        stream: {
          owner,
          workerIncarnation: 'incarnation',
          operationId: 'op',
          endpointId: null,
          streamNumber: 1,
          kind: 'process-stdout',
          direction: 'out',
          media: 'bytes',
          halfClose: 'unsupported',
          finalOffset: 4,
        },
        counters: {
          accepted: 4,
          written: 4,
          peerRead: null,
          retained: 4,
          discarded: 0,
        },
        oldestReplayableOffset: null,
        finalOffset: 4,
        outputComplete: true,
        disposition: 'complete',
        gaps: null,
        lineTiming: null,
        artifact: null,
      },
    ],
    startedAt: '2026-01-01T00:00:00.000Z',
    deadlineAt: '2026-01-01T00:10:00.000Z',
    expiresAt: null,
    heartbeatAt: '2026-01-01T00:00:01.000Z',
    resolved: {
      program: 'node',
      cwd: captureCwd,
      envBaselineId: 'env',
      engine: null,
      profile: null,
      interactive: null,
      backend: 'node-reference',
      cleanupScope: 'job',
    },
    retainedRange: { start: 0, end: 4 },
    artifacts: [],
    nativeError: null,
  };

  it('projects a complete public status without leaking internal fields', () => {
    const status = projectOperationStatus(facts);
    expect(status.version).toBe(7);
    expect(status.stages).toEqual([]);
    expect(status.streams[0]?.stream.streamNumber).toBe(1);
    expect(status.streams[0]?.disposition).toBe('complete');
    expect(status.cleanupComplete).toBe(true);
    expect(status.cleanupScope).toBe('job');
    // Projection copies, so later internal mutation cannot alter the record.
    (facts.streams[0]?.counters as { accepted: number }).accepted = 99;
    expect(status.streams[0]?.counters.accepted).toBe(4);
  });

  it('never reports proved certainty while cleanup is incomplete', () => {
    const queued = projectOperationStatus({
      ...facts,
      state: 'queued',
      terminal: null,
      terminalCause: null,
      cleanup: { scope: null, complete: false, certainty: 'proved' },
      outputComplete: false,
    });
    expect(queued.cleanupComplete).toBe(false);
    expect(queued.cleanupCertainty).toBe('uncertain');
  });

  it('never reports proved certainty on an incomplete stage cleanup', () => {
    const projected = projectOperationStatus({
      ...facts,
      stages: [
        {
          index: 0,
          state: 'draining',
          terminal: 'failed',
          exitCode: 1,
          signal: null,
          counters: { stdin: null, stdout: 0, stderr: 0 },
          gaps: null,
          stderrArtifact: null,
          cleanup: { scope: 'job', complete: false, certainty: 'proved' },
        },
      ],
    });
    expect(projected.stages[0]?.cleanup.complete).toBe(false);
    expect(projected.stages[0]?.cleanup.certainty).toBe('uncertain');
  });

  it('projects an operation ref and descriptor from the same facts', () => {
    const status = projectOperationStatus(facts);
    const ref = projectOperationRef(status);
    expect(ref).toEqual({
      owner,
      workerIncarnation: 'incarnation',
      operationId: 'op',
      requestId,
      lifetime: 'session',
      state: 'draining',
      terminal: 'succeeded',
    });
    const descriptor = projectOperationDescriptor(status, {
      createdAt: '2026-01-01T00:00:00.000Z',
      streams: { kind: 'process', stdin: null, stdout: null, stderr: null },
    });
    expect(descriptor.deadlineAt).toBe(facts.deadlineAt);
    expect(descriptor.streams.kind).toBe('process');
  });

  it('projects a resolved plan with the captured budgets', () => {
    const normalized = normalize(
      spawn({
        program: 'node',
        args: ['a'],
        stdin: 'pipe',
        output: { capture: 'artifact' },
      }),
    );
    if (!normalized.ok) {
      throw new Error('normalization failed');
    }
    const plan = projectResolvedPlan({
      normalized: normalized.value,
      envBaselineId: 'env',
      argvParser: 'direct-exec',
      program: process.execPath,
      backend: { native: 'node-reference', cleanupScope: null },
      warnings: ['ownership unavailable'],
    });
    expect(plan.kind).toBe('spawn');
    expect(plan.program).toBe(process.execPath);
    expect(plan.argv).toEqual(['a']);
    expect(plan.argvParser).toBe('direct-exec');
    expect(plan.stdin).toBe('pipe');
    expect(plan.endpoints).toEqual([]);
    expect(plan.budgets.capture).toBe('artifact');
    expect(plan.budgets.deadlineAt).toBeNull();
    expect(plan.budgets.deadlineMs).toBe(normalized.value.deadlineMs);
    expect(plan.warnings).toEqual(['ownership unavailable']);
  });

  describe('inventory pagination', () => {
    const op = (id: string) =>
      ({ operationId: id }) as unknown as OperationStatus;
    const ep = (id: string) =>
      ({ endpointId: id }) as unknown as EndpointDescriptor;

    it('pages operations and endpoints together without duplicates or starvation', () => {
      const operations = [op('op-b'), op('op-d')];
      const endpoints = [ep('ep-a'), ep('ep-c')];
      const first = pageInventory({ operations, endpoints, pageMax: 2 });
      expect(first.nextCursor).not.toBeNull();
      const second = pageInventory({
        operations,
        endpoints,
        pageMax: 2,
        cursor: first.nextCursor as string,
      });
      const operationIds = [...first.operations, ...second.operations].map(
        (entry) => entry.operationId,
      );
      expect(new Set(operationIds).size).toBe(2);
      const endpointIds = [...first.endpoints, ...second.endpoints].map(
        (entry) => entry.endpointId,
      );
      expect(endpointIds).toEqual(['ep-a', 'ep-c']);
      expect(second.nextCursor).toBeNull();
    });

    it('accepts a legacy operation-id cursor', () => {
      const page = pageInventory({
        operations: [op('op-a'), op('op-b')],
        endpoints: [ep('ep-a')],
        cursor: 'op-a',
        pageMax: 10,
      });
      expect(page.operations.map((entry) => entry.operationId)).toEqual([
        'op-b',
      ]);
      // A legacy operation cursor cannot un-visit endpoints that sort before it.
      expect(page.endpoints).toHaveLength(0);
    });
  });
});
