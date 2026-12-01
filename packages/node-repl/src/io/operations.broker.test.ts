import { descriptorHandle } from '../sessions/handles.js';

import { ManagedOperationSet } from '../sessions/managed-operations.js';
import { getEventListeners } from 'node:events';
import { mkdtemp, rm, readFile, stat, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';

import { describe, expect, it } from 'vitest';

import { createManagedIoContext } from './kernel-io-bridge.js';
import type { IoSpec, OperationError, StreamRef } from './types.js';
import type {
  CleanupFacts,
  SpawnInput,
  WriteOutcome,
} from './process-contract.js';
import type { PipelineSpawnInput } from './pipeline-contract.js';
import type { PipelineRetirementDecision } from './pipeline-consumer-contract.js';
import type {
  TerminalStreamAllocation,
  TerminalSpawnInput,
  TerminalSnapshot,
} from './terminal-contract.js';
import { DATA_FRAME_MAX } from './frame-codec.js';

import type {
  AdmissionCandidate,
  AdmissionService,
} from './admission-types.js';
import type { OutputStore } from './output-contract.js';

import {
  type ManagedOperationBroker,
  callerHash,
  normalizeSpawn,
} from './operations.js';

import {
  DiagnosticCollector,
  type DiagnosticErrorFact,
} from './diagnostics.js';
import type { CopyOperationBroker } from './copy.js';
import { CopyOperationBrokerImpl } from './copy-broker.js';

import {
  owner,
  requestId,
  limits,
  directories,
  descriptor,
  managedHandle,
  record,
  spawnSpec,
  harness,
  waitUntil,
  completeSuccess,
  statusOf,
  scriptedCloseStore,
} from './operations.broker.harness.js';
import type { FakeBackend } from './operations.broker.harness.js';

describe('I45 operation error observations', () => {
  it('records a held late launch failure once without emitting on reads or retained replay', async () => {
    const facts: DiagnosticErrorFact[] = [];
    const collector = new DiagnosticCollector({
      nowIso: () => new Date().toISOString(),
    });
    const { broker, backend, output } = await harness({
      diagnostics: {
        error: (fact) => {
          facts.push(fact);
          collector.error(fact);
        },
      },
    });
    let finish!: () => void;
    const gate = new Promise<void>((resolve) => {
      finish = resolve;
    });
    const failure: OperationError = {
      code: 'NATIVE_ERROR',
      phase: 'launch',
      message: 'fixture-private-payload',
      nativeCode: 'ENOENT',
      retryable: false,
      certainty: 'proved',
      requestId: 'fixture-private-payload',
      operationId: 'fixture-private-payload',
      partialOutput: { retainedBytes: 999 },
    };
    backend.spawn = async (input) => {
      backend.spawnInput = input;
      await gate;
      throw failure;
    };
    try {
      const run = await broker.run({
        session: managedHandle,
        requestId,
        spec: spawnSpec(),
        waitMs: 0,
      });
      if (!run.ok) throw run.error;
      await waitUntil(() => backend.spawnInput !== null);
      expect(facts).toHaveLength(0);
      const input = backend.spawnInput!;
      await input.onOutput('stdout', {
        offset: 0,
        bytes: Buffer.from('abc'),
        observation: null,
      });
      input.onCleanup({
        scope: 'job',
        complete: false,
        certainty: 'proved',
        pending: ['native'],
      });
      finish();
      await waitUntil(
        () =>
          statusOf(broker, run.value.operation.operationId).terminal !== null,
      );
      expect(facts).toHaveLength(1);
      expect(facts[0]).toEqual({
        code: 'NATIVE_ERROR',
        phase: 'launch',
        at: expect.any(String),
        requestId,
        operationId: run.value.operation.operationId,
        owner: { sessionId: owner.sessionId, generation: owner.generation },
        nativeCode: 'ENOENT',
        certainty: 'proved',
        partialOutput: { retainedBytes: 3 },
        cleanup: { scope: 'job', complete: false },
      });
      expect(new Date(facts[0]!.at).toISOString()).toBe(facts[0]!.at);
      expect(JSON.stringify(facts)).not.toContain('fixture-private-payload');
      expect(collector.errorWindow(owner).facts).toHaveLength(1);
      input.onFailure({ ...failure });
      statusOf(broker, run.value.operation.operationId);
      await broker.wait({
        session: managedHandle,
        operation: run.value.operation.operationId,
        maxWaitMs: 0,
      });
      const retried = await broker.run({
        session: managedHandle,
        requestId,
        spec: spawnSpec(),
        waitMs: 0,
      });
      expect(retried.ok).toBe(true);
      expect(facts).toHaveLength(1);
      expect(backend.allocations).toBe(1);
    } finally {
      finish();
      await broker.dispose();
      await output.close();
    }
  });

  it('records first forced-close failure adoption once across later cleanup replay', async () => {
    const facts: DiagnosticErrorFact[] = [];
    const { broker, backend, registry, output } = await harness({
      diagnostics: {
        error: (fact) => {
          facts.push(fact);
        },
      },
    });
    try {
      const run = await broker.run({
        session: managedHandle,
        requestId,
        spec: spawnSpec(),
        waitMs: 50,
      });
      if (!run.ok) throw run.error;
      await waitUntil(() => backend.spawnInput !== null);
      const input = backend.spawnInput!;
      const end = {
        kind: 'forced-close' as const,
        observedOffset: 0,
        cause: 'stream-reset' as const,
      };
      input.onProducerEnd('stdout', end);
      expect(statusOf(broker, run.value.operation.operationId).terminal).toBe(
        'failed',
      );
      expect(facts.filter((fact) => fact.code === 'STREAM_GAP')).toHaveLength(
        1,
      );
      input.onProducerEnd('stdout', end);
      input.onProducerEnd('stderr', { kind: 'eof', finalOffset: 0 });
      await waitUntil(() => registry.last()?.released === true);
      expect(facts.filter((fact) => fact.code === 'STREAM_GAP')).toHaveLength(
        1,
      );
    } finally {
      await broker.dispose();
      await output.close();
    }
  });

  it('keeps first failure and resource ownership when the diagnostic observer throws', async () => {
    const facts: DiagnosticErrorFact[] = [];
    const { broker, backend, registry, output } = await harness({
      diagnostics: {
        error: (fact) => {
          facts.push(fact);
          throw new Error('fixture observer unavailable');
        },
      },
      limitOverrides: { cancellation: { cleanupObjectiveMs: 30 } },
    });
    backend.cleanupFacts = {
      scope: 'job',
      complete: false,
      certainty: 'uncertain',
      pending: ['native'],
    };
    backend.releaseFacts = backend.cleanupFacts;
    const proved: CleanupFacts = {
      scope: 'job',
      complete: true,
      certainty: 'proved',
      pending: [],
    };
    try {
      const run = await broker.run({
        session: managedHandle,
        requestId,
        spec: spawnSpec(),
        waitMs: 50,
      });
      if (!run.ok) throw run.error;
      await waitUntil(() => backend.spawnInput !== null);
      const input = backend.spawnInput!;
      input.onProducerEnd('stdout', { kind: 'eof', finalOffset: 0 });
      input.onProducerEnd('stderr', { kind: 'eof', finalOffset: 0 });
      const failure: OperationError = {
        code: 'NATIVE_ERROR',
        phase: 'write',
        message: 'fixture write failed',
        nativeCode: 'fixture-private-payload',
        certainty: 'uncertain',
        retryable: false,
      };
      expect(() => input.onFailure(failure)).not.toThrow();
      expect(facts).toHaveLength(1);
      expect(facts[0]).not.toHaveProperty('nativeCode');
      expect(statusOf(broker, run.value.operation.operationId)).toMatchObject({
        terminal: 'failed',
        terminalCause: { kind: 'resource', error: failure },
      });
      await waitUntil(() => backend.releaseCalls > 0);
      expect(registry.last()?.released).toBe(false);
      expect(
        output.diagnosticSnapshot!().dimensions.find(
          (row) => row.name === 'bytes.queuedGlobal',
        )!.used,
      ).toBeGreaterThan(0);
      input.onFailure({ ...failure });
      expect(facts).toHaveLength(1);
      backend.cleanupFacts = proved;
      backend.releaseFacts = proved;
      input.onCleanup(proved);
      await waitUntil(() => registry.last()?.released === true);
      expect(statusOf(broker, run.value.operation.operationId).terminal).toBe(
        'failed',
      );
      expect(facts).toHaveLength(1);
    } finally {
      backend.cleanupFacts = proved;
      backend.releaseFacts = proved;
      await broker.dispose();
      await output.close();
    }
  });
});

describe('I45 fresh control error observations', () => {
  it('counts fresh rejected writes even with a reused error object, but not write-ID replay', async () => {
    const facts: DiagnosticErrorFact[] = [];
    const { broker, backend, output } = await harness({
      diagnostics: {
        error: (fact) => {
          facts.push(fact);
        },
      },
    });
    const failure: OperationError = {
      code: 'NATIVE_ERROR',
      phase: 'write',
      message: 'fixture rejected write',
      nativeCode: 5,
      retryable: false,
      certainty: 'proved',
    };
    let calls = 0;
    backend.write = async () => {
      calls++;
      return {
        kind: 'rejected',
        acceptedBytes: 0,
        writtenBytes: 0,
        certainty: 'proved',
        error: failure,
      };
    };
    try {
      const run = await broker.run({
        session: managedHandle,
        requestId,
        spec: spawnSpec({ stdin: 'pipe' }),
        waitMs: 50,
      });
      if (!run.ok) throw run.error;
      await waitUntil(() => backend.spawnInput !== null);
      const selector = {
        operation: run.value.operation.operationId,
        streamNumber: backend.spawnInput!.streams.stdin!.streamNumber,
        direction: 'in' as const,
      };
      const write = (writeId: string) =>
        broker.write({
          session: managedHandle,
          selector,
          writeId,
          offset: 0,
          bytes: Buffer.from('x'),
        });
      expect((await write('first')).ok).toBe(false);
      expect((await write('first')).ok).toBe(false);
      expect(facts).toHaveLength(1);
      expect(calls).toBe(1);
      expect((await write('second')).ok).toBe(false);
      expect(facts).toHaveLength(2);
      expect(calls).toBe(2);
      expect(facts.every((fact) => fact.nativeCode === 5)).toBe(true);
      expect(statusOf(broker, selector.operation).terminal).toBeNull();
    } finally {
      await broker.dispose();
      await output.close();
    }
  });

  it.each(['before', 'after'] as const)(
    'counts a write error once when its exact callback arrives %s the response',
    async (order) => {
      const facts: DiagnosticErrorFact[] = [];
      const { broker, backend, output } = await harness({
        diagnostics: {
          error: (fact) => {
            facts.push(fact);
          },
        },
      });
      const failure: OperationError = {
        code: 'NATIVE_ERROR',
        phase: 'write',
        message: 'fixture failed write',
        retryable: false,
        certainty: 'uncertain',
      };
      backend.write = async () => {
        if (order === 'before') backend.spawnInput!.onFailure(failure);
        throw failure;
      };
      try {
        const run = await broker.run({
          session: managedHandle,
          requestId,
          spec: spawnSpec({ stdin: 'pipe' }),
          waitMs: 50,
        });
        if (!run.ok) throw run.error;
        await waitUntil(() => backend.spawnInput !== null);
        const selector = {
          operation: run.value.operation.operationId,
          streamNumber: backend.spawnInput!.streams.stdin!.streamNumber,
          direction: 'in' as const,
        };
        expect(
          (
            await broker.write({
              session: managedHandle,
              selector,
              writeId: 'one',
              offset: 0,
              bytes: Buffer.from('x'),
            })
          ).ok,
        ).toBe(false);
        expect(facts).toHaveLength(1);
        if (order === 'after') backend.spawnInput!.onFailure(failure);
        backend.spawnInput!.onFailure(failure);
        expect(facts).toHaveLength(1);
      } finally {
        await broker.dispose();
        await output.close();
      }
    },
  );

  it('observes one late fence failure while repeated queued-fence observations stay silent', async () => {
    const facts: DiagnosticErrorFact[] = [];
    const { broker, backend, output } = await harness({
      diagnostics: {
        error: (fact) => {
          facts.push(fact);
        },
      },
    });
    const failure: OperationError = {
      code: 'NATIVE_ERROR',
      phase: 'close',
      message: 'fixture fence failed',
      retryable: false,
    };
    let calls = 0;
    backend.closeStdin = async ({ finalOffset }) =>
      ++calls === 1
        ? { kind: 'accepted', fence: 'queued', finalOffset }
        : {
            kind: 'rejected',
            acceptedBytes: 0,
            certainty: 'proved',
            error: { ...failure },
          };
    try {
      const run = await broker.run({
        session: managedHandle,
        requestId,
        spec: spawnSpec({ stdin: 'pipe' }),
        waitMs: 50,
      });
      if (!run.ok) throw run.error;
      await waitUntil(() => backend.spawnInput !== null);
      const selector = {
        operation: run.value.operation.operationId,
        streamNumber: backend.spawnInput!.streams.stdin!.streamNumber,
        direction: 'in' as const,
      };
      const close = () =>
        broker.closeStdin({ session: managedHandle, selector, finalOffset: 0 });
      expect((await close()).ok).toBe(true);
      expect(facts).toHaveLength(0);
      expect((await close()).ok).toBe(false);
      expect(facts).toHaveLength(1);
      expect((await close()).ok).toBe(false);
      expect(facts).toHaveLength(1);
      expect(calls).toBe(3);
      expect(statusOf(broker, selector.operation).terminal).toBeNull();
    } finally {
      await broker.dispose();
      await output.close();
    }
  });

  it('counts fresh resize commands but only one failure for each retained terminal close scope', async () => {
    const facts: DiagnosticErrorFact[] = [];
    const { broker, backend, output } = await harness({
      diagnostics: {
        error: (fact) => {
          facts.push(fact);
        },
      },
    });
    backend.caps = { ...backend.caps, terminalProtocol: 1 };
    const failure: OperationError = {
      code: 'NATIVE_ERROR',
      phase: 'close',
      message: 'fixture control failed',
      retryable: false,
    };
    backend.resizeTerminal = async () => {
      throw failure;
    };
    let closeCalls = 0;
    backend.closeTerminal = async () => {
      closeCalls++;
      if (closeCalls === 1)
        return {
          closed: false,
          closedDirections: [],
          disposition: 'drained',
          discarded: [],
          pendingCleanup: ['console'],
        };
      throw { ...failure };
    };
    try {
      const run = await broker.run({
        session: managedHandle,
        requestId,
        spec: { kind: 'spawn', program: process.execPath, mode: 'terminal' },
        waitMs: 50,
      });
      if (!run.ok) throw run.error;
      await waitUntil(() => backend.terminalInput !== null);
      const operation = run.value.operation.operationId;
      for (let index = 0; index < 2; index++)
        expect(
          (
            await broker.resize({
              session: managedHandle,
              operation,
              cols: 90,
              rows: 30,
            })
          ).ok,
        ).toBe(false);
      expect(facts).toHaveLength(2);
      const selector = {
        operation,
        streamNumber: backend.terminalInput!.streams.output.streamNumber,
        direction: 'out' as const,
      };
      const close = () =>
        broker.closeTerminal({
          session: managedHandle,
          selector,
          direction: 'out',
        });
      expect((await close()).ok).toBe(true);
      expect(facts).toHaveLength(2);
      expect((await close()).ok).toBe(false);
      expect(facts).toHaveLength(3);
      expect((await close()).ok).toBe(false);
      expect(facts).toHaveLength(3);
      expect(
        (await broker.closeTerminal({ session: managedHandle, selector })).ok,
      ).toBe(false);
      expect(facts).toHaveLength(4);
      expect(statusOf(broker, operation).terminal).toBeNull();
    } finally {
      await broker.dispose();
      await output.close();
    }
  });

  it('does not use one callback observation to suppress two concurrently failed resize commands', async () => {
    const facts: DiagnosticErrorFact[] = [];
    const { broker, backend, output } = await harness({
      diagnostics: {
        error: (fact) => {
          facts.push(fact);
        },
      },
    });
    backend.caps = { ...backend.caps, terminalProtocol: 1 };
    const failure: OperationError = {
      code: 'NATIVE_ERROR',
      phase: 'running',
      message: 'fixture shared failure',
      retryable: false,
    };
    let finish!: () => void;
    const gate = new Promise<void>((resolve) => {
      finish = resolve;
    });
    let calls = 0;
    backend.resizeTerminal = async () => {
      calls++;
      await gate;
      throw failure;
    };
    try {
      const run = await broker.run({
        session: managedHandle,
        requestId,
        spec: { kind: 'spawn', program: process.execPath, mode: 'terminal' },
        waitMs: 50,
      });
      if (!run.ok) throw run.error;
      await waitUntil(() => backend.terminalInput !== null);
      const resize = () =>
        broker.resize({
          session: managedHandle,
          operation: run.value.operation.operationId,
          cols: 90,
          rows: 30,
        });
      const first = resize();
      const second = resize();
      await waitUntil(() => calls === 2);
      backend.terminalInput!.onFailure(failure);
      expect(facts).toHaveLength(1);
      finish();
      const results = await Promise.all([first, second]);
      expect(results.every((result) => !result.ok)).toBe(true);
      expect(facts).toHaveLength(2);
    } finally {
      finish();
      await broker.dispose();
      await output.close();
    }
  });
});

describe('I45 operation lifecycle timings', () => {
  it.each(['bytes', 'pipeline', 'terminal'] as const)(
    'measures one actual held %s launch call, not retained observation',
    async (mode) => {
      let now = 10;
      const timings: Array<{
        stage: string;
        duration: number;
        owner: unknown;
      }> = [];
      const { broker, backend, output } = await harness({
        diagnosticNowMs: () => now,
        diagnostics: {
          error: () => undefined,
          timing: (stage, duration, owner) => {
            timings.push({ stage, duration, owner });
          },
        },
      });
      backend.caps = { ...backend.caps, pipeline: true, terminalProtocol: 1 };
      let finish!: () => void;
      const gate = new Promise<void>((resolve) => {
        finish = resolve;
      });
      let entered = false;
      const original =
        mode === 'terminal'
          ? backend.spawnTerminal.bind(backend)
          : mode === 'pipeline'
            ? backend.spawnPipeline.bind(backend)
            : backend.spawn.bind(backend);
      if (mode === 'terminal')
        backend.spawnTerminal = async (input) => {
          entered = true;
          await gate;
          await (original as FakeBackend['spawnTerminal'])(input);
        };
      else if (mode === 'pipeline')
        backend.spawnPipeline = async (input) => {
          entered = true;
          await gate;
          await (original as FakeBackend['spawnPipeline'])(input);
        };
      else
        backend.spawn = async (input) => {
          entered = true;
          await gate;
          await (original as FakeBackend['spawn'])(input);
        };
      const spec: IoSpec =
        mode === 'pipeline'
          ? {
              kind: 'pipeline',
              completion: 'strict',
              stdin: 'closed',
              stages: [
                { program: process.execPath },
                { program: process.execPath },
              ],
            }
          : spawnSpec({ mode });
      try {
        const run = await broker.run({
          session: managedHandle,
          requestId,
          spec,
          waitMs: 0,
        });
        if (!run.ok) throw run.error;
        await waitUntil(() => entered);
        expect(timings).toEqual([]);
        now = 47;
        finish();
        await waitUntil(
          () =>
            statusOf(broker, run.value.operation.operationId).state ===
            'running',
        );
        expect(timings).toEqual([
          {
            stage: 'launch',
            duration: 37,
            owner: { sessionId: owner.sessionId, generation: owner.generation },
          },
        ]);
        now = 100;
        await broker.wait({
          session: managedHandle,
          operation: run.value.operation.operationId,
          maxWaitMs: 0,
        });
        await broker.run({
          session: managedHandle,
          requestId,
          spec,
          waitMs: 0,
        });
        expect(timings).toHaveLength(1);
      } finally {
        finish();
        await broker.dispose();
        await output.close();
      }
    },
  );

  it.each(['synchronous', 'asynchronous'] as const)(
    'measures a %s launch refusal without changing the failed outcome',
    async (mode) => {
      let now = 10;
      const samples: number[] = [];
      const { broker, backend, output } = await harness({
        diagnosticNowMs: () => now,
        diagnostics: {
          error: () => undefined,
          timing: (stage, duration) => {
            if (stage === 'launch') samples.push(duration);
          },
        },
      });
      backend.spawn = () => {
        now = 19;
        const error = new Error('fixture launch refused');
        if (mode === 'synchronous') throw error;
        return Promise.reject(error);
      };
      try {
        const run = await broker.run({
          session: managedHandle,
          requestId,
          spec: spawnSpec(),
          waitMs: 0,
        });
        if (!run.ok) throw run.error;
        await waitUntil(
          () =>
            statusOf(broker, run.value.operation.operationId).terminal !== null,
        );
        expect(statusOf(broker, run.value.operation.operationId).terminal).toBe(
          'failed',
        );
        expect(samples).toEqual([9]);
      } finally {
        await broker.dispose();
        await output.close();
      }
    },
  );

  it('retains first cleanup intent across native, output and durable settlement despite throwing timing observers', async () => {
    let now = 0;
    const timings: Array<{ stage: string; duration: number; owner: unknown }> =
      [];
    let finishOutput!: () => void;
    const outputGate = new Promise<void>((resolve) => {
      finishOutput = resolve;
    });
    let outputEntered = false;
    const { broker, backend, registry, admission, output } = await harness({
      diagnosticNowMs: () => now,
      diagnostics: {
        error: () => undefined,
        timing: (stage, duration, owner) => {
          timings.push({ stage, duration, owner });
          throw new Error('fixture observer unavailable');
        },
      },
      wrapStore: (store) => {
        const prepare = store.prepare.bind(store);
        store.prepare = (...args) => {
          const prepared = prepare(...args);
          if (!prepared.ok) return prepared;
          const close = prepared.value.closeSinks.bind(prepared.value);
          prepared.value.closeSinks = async () => {
            outputEntered = true;
            await outputGate;
            return close();
          };
          return prepared;
        };
        return store;
      },
    });
    const proved: CleanupFacts = {
      scope: 'job',
      complete: true,
      certainty: 'proved',
      pending: [],
    };
    backend.cleanupFacts = {
      scope: 'job',
      complete: false,
      certainty: 'uncertain',
      pending: ['native'],
    };
    let finishNative!: () => void;
    const nativeGate = new Promise<void>((resolve) => {
      finishNative = resolve;
    });
    let nativeEntered = false;
    backend.release = async () => {
      nativeEntered = true;
      await nativeGate;
      return proved;
    };
    let finishDurable!: () => void;
    const durableGate = new Promise<void>((resolve) => {
      finishDurable = resolve;
    });
    let durableEntered = false;
    const transition = admission.transition.bind(admission);
    admission.transition = async (expected, event) => {
      if (event.kind === 'resolve') {
        durableEntered = true;
        await durableGate;
      }
      return transition(expected, event);
    };
    const cleanupSamples = () =>
      timings.filter((item) => item.stage === 'cleanup');
    try {
      const run = await broker.run({
        session: managedHandle,
        requestId,
        spec: spawnSpec(),
        waitMs: 50,
      });
      if (!run.ok) throw run.error;
      await waitUntil(() => backend.spawnInput !== null);
      const input = backend.spawnInput!;
      input.onProducerEnd('stdout', { kind: 'eof', finalOffset: 0 });
      input.onProducerEnd('stderr', { kind: 'eof', finalOffset: 0 });
      now = 100;
      await broker.cancel({
        session: managedHandle,
        operation: run.value.operation.operationId,
      });
      await waitUntil(() => nativeEntered);
      expect(cleanupSamples()).toEqual([]);
      now = 150;
      backend.cleanupFacts = proved;
      finishNative();
      await waitUntil(() => outputEntered);
      expect(cleanupSamples()).toEqual([]);
      expect(registry.last()?.released).toBe(false);
      now = 180;
      finishOutput();
      await waitUntil(() => durableEntered);
      expect(cleanupSamples()).toEqual([]);
      now = 240;
      finishDurable();
      await waitUntil(() => registry.last()?.released === true);
      expect(cleanupSamples()).toEqual([
        {
          stage: 'cleanup',
          duration: 140,
          owner: { sessionId: owner.sessionId, generation: owner.generation },
        },
      ]);
      expect(statusOf(broker, run.value.operation.operationId).terminal).toBe(
        'cancelled',
      );
      now = 300;
      await broker.dispose();
      expect(cleanupSamples()).toHaveLength(1);
    } finally {
      finishNative();
      finishOutput();
      finishDurable();
      await broker.dispose();
      await output.close();
    }
  });

  it('carries cleanup timing across a held unsubmitted allocation without a launch sample', async () => {
    let now = 0;
    const timings: Array<{ stage: string; duration: number }> = [];
    const { broker, backend, registry, output } = await harness({
      diagnosticNowMs: () => now,
      diagnostics: {
        error: () => undefined,
        timing: (stage, duration) => {
          timings.push({ stage, duration });
        },
      },
    });
    const allocate = backend.allocateStreams.bind(backend);
    let finishAllocation!: () => void;
    const gate = new Promise<void>((resolve) => {
      finishAllocation = resolve;
    });
    let entered = false;
    backend.allocateStreams = async (claim, config) => {
      entered = true;
      await gate;
      return allocate(claim, config);
    };
    let finishRelease!: () => void;
    const releaseGate = new Promise<void>((resolve) => {
      finishRelease = resolve;
    });
    let releaseEntered = false;
    backend.release = async () => {
      releaseEntered = true;
      await releaseGate;
      return backend.releaseFacts;
    };
    try {
      const run = await broker.run({
        session: managedHandle,
        requestId,
        spec: spawnSpec(),
        waitMs: 0,
      });
      if (!run.ok) throw run.error;
      await waitUntil(() => entered);
      now = 10;
      await broker.cancel({
        session: managedHandle,
        operation: run.value.operation.operationId,
      });
      now = 20;
      finishAllocation();
      await waitUntil(() => releaseEntered);
      expect(timings).toEqual([]);
      now = 70;
      finishRelease();
      await waitUntil(() => registry.last()?.rolledBack === true);
      expect(timings).toEqual([{ stage: 'cleanup', duration: 60 }]);
    } finally {
      finishAllocation();
      finishRelease();
      await broker.dispose();
      await output.close();
    }
  });

  it.each(['regressed', 'unavailable'] as const)(
    'omits launch duration when the host clock is %s instead of inventing zero',
    async (mode) => {
      let now = 10;
      let unavailable = false;
      const samples: number[] = [];
      const { broker, backend, output } = await harness({
        diagnosticNowMs: () => {
          if (unavailable) throw new Error('fixture clock unavailable');
          return now;
        },
        diagnostics: {
          error: () => undefined,
          timing: (stage, duration) => {
            if (stage === 'launch') samples.push(duration);
          },
        },
      });
      backend.spawn = async (input) => {
        backend.spawnInput = input;
        now = 9;
        unavailable = mode === 'unavailable';
      };
      try {
        const run = await broker.run({
          session: managedHandle,
          requestId,
          spec: spawnSpec(),
          waitMs: 50,
        });
        if (!run.ok) throw run.error;
        await waitUntil(
          () =>
            statusOf(broker, run.value.operation.operationId).state ===
            'running',
        );
        expect(samples).toEqual([]);
      } finally {
        unavailable = false;
        await broker.dispose();
        await output.close();
      }
    },
  );
});

describe('I45 operation native observations', () => {
  it('stamps lease revocation immediately and leaves regressed clock age unknown', async () => {
    const { broker, backend, registry, output } = await harness({
      limitOverrides: { cancellation: { cleanupObjectiveMs: 30 } },
    });
    backend.cleanupFacts = {
      scope: 'job',
      complete: false,
      certainty: 'uncertain',
      pending: ['native'],
    };
    backend.releaseFacts = backend.cleanupFacts;
    try {
      const run = await broker.run({
        session: managedHandle,
        requestId,
        spec: spawnSpec(),
        waitMs: 50,
      });
      if (!run.ok) throw run.error;
      await waitUntil(() => backend.spawnInput !== null);
      registry.last()!.revoke();
      backend.advance(7);
      expect(broker.diagnosticNativeOperations()).toMatchObject({
        available: true,
        value: [{ requested: true, ageMs: 7 }],
      });
      backend.advance(-8);
      expect(broker.diagnosticNativeOperations()).toMatchObject({
        available: true,
        value: [{ requested: true, ageMs: null }],
      });
    } finally {
      backend.cleanupFacts = {
        scope: 'job',
        complete: true,
        certainty: 'proved',
        pending: [],
      };
      backend.releaseFacts = backend.cleanupFacts;
      await broker.dispose();
      await output.close();
    }
  });

  it('never invents a first-intent timestamp when the captured clock is unavailable', async () => {
    const { broker, backend, output } = await harness({
      limitOverrides: { cancellation: { cleanupObjectiveMs: 30 } },
    });
    backend.cleanupFacts = {
      scope: 'job',
      complete: false,
      certainty: 'uncertain',
      pending: ['native'],
    };
    backend.releaseFacts = backend.cleanupFacts;
    let available = true;
    let now = 1000;
    backend.clock = () => ({
      capability: { kind: 'monotonic', suspendAware: true },
      nowMs: () => {
        if (!available) throw new Error('clock unavailable');
        return now;
      },
    });
    try {
      const run = await broker.run({
        session: managedHandle,
        requestId,
        spec: spawnSpec(),
        waitMs: 50,
      });
      if (!run.ok) throw run.error;
      await waitUntil(() => backend.spawnInput !== null);
      available = false;
      await broker.cancel({
        session: managedHandle,
        operation: run.value.operation.operationId,
      });
      expect(broker.diagnosticNativeOperations()).toMatchObject({
        available: true,
        value: [{ requested: true, ageMs: null }],
      });
      available = true;
      now = 2000;
      expect(broker.diagnosticNativeOperations()).toMatchObject({
        available: true,
        value: [{ requested: true, ageMs: null }],
      });
    } finally {
      available = true;
      backend.cleanupFacts = {
        scope: 'job',
        complete: true,
        certainty: 'proved',
        pending: [],
      };
      backend.releaseFacts = backend.cleanupFacts;
      await broker.dispose();
      await output.close();
    }
  });
  it('reads healthy work without side effects and preserves first intent age across retries', async () => {
    const { broker, backend, output } = await harness({
      limitOverrides: { cancellation: { cleanupObjectiveMs: 30 } },
    });
    backend.cleanupFacts = {
      scope: 'job',
      complete: false,
      certainty: 'uncertain',
      pending: ['native'],
    };
    backend.releaseFacts = backend.cleanupFacts;
    try {
      const run = await broker.run({
        session: managedHandle,
        requestId,
        spec: spawnSpec(),
        waitMs: 50,
      });
      if (!run.ok) throw run.error;
      await waitUntil(() => backend.spawnInput !== null);
      const selector = {
        sessionId: owner.sessionId,
        generation: owner.generation,
      };
      const healthy = broker.diagnosticNativeOperations(selector);
      expect(healthy).toMatchObject({
        available: true,
        value: [
          {
            operationId: run.value.operation.operationId,
            owner: selector,
            requested: false,
            nativeProved: false,
            ageMs: null,
            objectiveMs: 30,
          },
        ],
      });
      expect(backend.releaseCalls).toBe(0);
      expect(backend.cancelRequested).toBe(false);
      await broker.cancel({
        session: managedHandle,
        operation: run.value.operation.operationId,
      });
      backend.advance(20);
      const getClock = backend.clock.bind(backend);
      backend.clock = () => {
        throw new Error('diagnostics must not acquire a clock or initialize');
      };
      const observed = broker.diagnosticNativeOperations(selector);
      backend.clock = getClock;
      expect(observed).toMatchObject({
        available: true,
        value: [
          { requested: true, nativeProved: false, ageMs: 20, objectiveMs: 30 },
        ],
      });
      if (observed.available)
        (observed.value[0]!.owner as { generation: number }).generation = 999;
      expect(
        broker.diagnosticNativeOperations({
          sessionId: owner.sessionId,
          generation: 999,
        }),
      ).toEqual({ available: true, value: [] });
      await broker.dispose();
      backend.advance(25);
      expect(broker.diagnosticNativeOperations(selector)).toMatchObject({
        available: true,
        value: [{ ageMs: 45, requested: true, nativeProved: false }],
      });
    } finally {
      backend.cleanupFacts = {
        scope: 'job',
        complete: true,
        certainty: 'proved',
        pending: [],
      };
      backend.releaseFacts = backend.cleanupFacts;
      await broker.dispose();
      await output.close();
    }
  });

  it('deduplicates held bootstrap and live entry while retaining requested age until late proof', async () => {
    const { broker, backend, output } = await harness({
      limitOverrides: { cancellation: { cleanupObjectiveMs: 30 } },
    });
    const allocate = backend.allocateStreams.bind(backend);
    let entered = false;
    let finish!: () => void;
    const gate = new Promise<void>((resolve) => {
      finish = resolve;
    });
    backend.allocateStreams = async (claim, config) => {
      entered = true;
      await gate;
      return allocate(claim, config);
    };
    backend.releaseFacts = {
      scope: 'job',
      complete: false,
      certainty: 'uncertain',
      pending: ['bootstrap'],
    };
    try {
      const run = await broker.run({
        session: managedHandle,
        requestId,
        spec: spawnSpec(),
        waitMs: 0,
      });
      if (!run.ok) throw run.error;
      await waitUntil(() => entered);
      await broker.cancel({
        session: managedHandle,
        operation: run.value.operation.operationId,
      });
      backend.advance(10);
      expect(broker.diagnosticNativeOperations()).toMatchObject({
        available: true,
        value: [
          {
            operationId: run.value.operation.operationId,
            ageMs: 10,
            nativeProved: false,
          },
        ],
      });
      const before = broker.diagnosticNativeOperations();
      if (before.available) expect(before.value).toHaveLength(1);
      finish();
      await waitUntil(() => backend.releaseCalls > 0);
      backend.advance(15);
      expect(broker.diagnosticNativeOperations()).toMatchObject({
        available: true,
        value: [{ ageMs: 25, requested: true, nativeProved: false }],
      });
      backend.releaseFacts = {
        scope: 'job',
        complete: true,
        certainty: 'proved',
        pending: [],
      };
      await broker.reconcileBootstrap();
      expect(broker.diagnosticNativeOperations()).toMatchObject({
        available: true,
        value: [{ ageMs: 25, requested: true, nativeProved: true }],
      });
    } finally {
      finish();
      backend.releaseFacts = {
        scope: 'job',
        complete: true,
        certainty: 'proved',
        pending: [],
      };
      await broker.reconcileBootstrap();
      await broker.dispose();
      await output.close();
    }
  });

  it('separates proved native operation cleanup from pending host or outer-worker settlement', async () => {
    const { broker, backend, output } = await harness({
      limitOverrides: { cancellation: { cleanupObjectiveMs: 30 } },
    });
    backend.releaseFacts = {
      scope: 'job',
      complete: false,
      certainty: 'uncertain',
      pending: ['outer-worker'],
    };
    try {
      const run = await broker.run({
        session: managedHandle,
        requestId,
        spec: spawnSpec(),
        waitMs: 50,
      });
      if (!run.ok) throw run.error;
      await waitUntil(() => backend.spawnInput !== null);
      await broker.cancel({
        session: managedHandle,
        operation: run.value.operation.operationId,
      });
      backend.spawnInput!.onCleanup({
        scope: 'job',
        complete: true,
        certainty: 'proved',
        pending: [],
      });
      await waitUntil(() => backend.releaseCalls > 0);
      expect(broker.diagnostics().finalized).toBe(0);
      expect(broker.diagnosticNativeOperations()).toMatchObject({
        available: true,
        value: [{ requested: true, nativeProved: true }],
      });
    } finally {
      backend.releaseFacts = {
        scope: 'job',
        complete: true,
        certainty: 'proved',
        pending: [],
      };
      await broker.dispose();
      await output.close();
    }
  });
});

describe('unsubmitted native ownership correction', () => {
  it('holds the real session lease and output reservation until exact native release proof', async () => {
    let cancelAfterPrepare: (operationId: string) => void = () => undefined;
    let outputRollbacks = 0;
    const { broker, backend, registry, admission, output } = await harness({
      limitOverrides: { cancellation: { cleanupObjectiveMs: 30 } },
      wrapStore: (store) => {
        const prepare = store.prepare.bind(store);
        store.prepare = (...args) => {
          const prepared = prepare(...args);
          if (!prepared.ok) return prepared;
          const rollback = prepared.value.rollbackUnsubmitted.bind(
            prepared.value,
          );
          prepared.value.rollbackUnsubmitted = () => {
            outputRollbacks++;
            return rollback();
          };
          cancelAfterPrepare(args[0][0]!.stream.operationId!);
          return prepared;
        };
        return store;
      },
    });
    const capacity = new ManagedOperationSet(admission);
    let leaseRollbacks = 0;
    registry.acquireManagedOperation = async (
      _session,
      operationId,
      id,
      resources,
    ) => {
      const lease = capacity.reserve(
        operationId,
        id,
        {
          owner,
          configVersion: 1,
          cwd: registry.captureCwd,
          env: registry.captureEnv,
          limits: registry.brokerLimits,
        },
        resources,
        () => undefined,
      );
      const rollback = lease.rollbackUnsubmitted;
      lease.rollbackUnsubmitted = () => {
        leaseRollbacks++;
        rollback();
      };
      return { ok: true, result: lease };
    };
    cancelAfterPrepare = (operationId) => {
      void broker.cancel({ session: managedHandle, operation: operationId });
    };
    backend.caps = { ...backend.caps, terminalProtocol: 1 };
    const pending: CleanupFacts = {
      scope: 'job',
      complete: false,
      certainty: 'uncertain',
      pending: ['native-owner'],
    };
    const proved: CleanupFacts = {
      scope: 'job',
      complete: true,
      certainty: 'proved',
      pending: [],
    };
    let finish!: (facts: CleanupFacts) => void;
    let calls = 0;
    backend.releaseFacts = pending;
    backend.release = async () => {
      calls++;
      return calls === 1
        ? new Promise((resolve) => {
            finish = resolve;
          })
        : backend.releaseFacts;
    };
    const queuedBytes = () =>
      output.diagnosticSnapshot!().dimensions.find(
        (item) => item.name === 'bytes.queuedGlobal',
      )!.used;
    try {
      const run = await broker.run({
        session: managedHandle,
        requestId,
        spec: { kind: 'spawn', program: process.execPath, mode: 'terminal' },
        waitMs: 0,
      });
      if (!run.ok) throw run.error;
      await waitUntil(() => calls === 1);
      expect({
        leases: capacity.size,
        leaseRollbacks,
        outputRollbacks,
        outputHeld: queuedBytes() > 0,
      }).toEqual({
        leases: 1,
        leaseRollbacks: 0,
        outputRollbacks: 0,
        outputHeld: true,
      });
      finish(pending);
      const disposing = await broker.dispose();
      expect(disposing.pending).toContain(run.value.operation.operationId);
      expect(capacity.size).toBe(1);
      expect(queuedBytes()).toBeGreaterThan(0);
      backend.releaseFacts = proved;
      await broker.reconcileBootstrap();
      await broker.dispose();
      await waitUntil(() => capacity.size === 0);
      expect({
        leaseRollbacks,
        outputRollbacks,
        queuedBytes: queuedBytes(),
      }).toEqual({ leaseRollbacks: 1, outputRollbacks: 1, queuedBytes: 0 });
      await broker.dispose();
      expect(leaseRollbacks).toBe(1);
      expect(outputRollbacks).toBe(1);
      expect(backend.terminalInput).toBeNull();
    } finally {
      backend.releaseFacts = proved;
      finish?.(proved);
      await broker.reconcileBootstrap();
      await broker.dispose();
      await output.close();
    }
  });
});

function terminalSnapshot(
  input: TerminalSpawnInput,
  patch: Partial<TerminalSnapshot> = {},
): TerminalSnapshot {
  return {
    version: 1,
    revision: 1,
    streams: {
      input: input.streams.input.streamNumber,
      output: input.streams.output.streamNumber,
    },
    launch: { state: 'launched', pid: 1, error: null },
    geometry: { ...input.config.terminal, requestId: 'launch' },
    console: {
      kind: 'conpty',
      creation: 'created',
      closeRequested: false,
      closeReturned: false,
    },
    input: {
      source:
        typeof input.config.stdin === 'object' ? 'file' : input.config.stdin,
      counters: {
        accepted: 0,
        written: 0,
        peerRead: null,
        retained: 0,
        discarded: 0,
      },
      fence: null,
      closed: false,
      discarded: null,
    },
    output: {
      readOffset: 0,
      acknowledgedOffset: 0,
      end: null,
      closed: false,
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
      certainty: 'proved',
      pending: ['console'],
    },
    ...patch,
  };
}

describe('I43 terminal broker', () => {
  it('records proved terminal launch before early exit and the accepted spawn continuation', async () => {
    const h = await harness();
    const { broker, backend, output } = h;
    backend.caps = { ...backend.caps, terminalProtocol: 1 };
    const proved = backend.releaseFacts;
    backend.cleanupFacts = backend.releaseFacts = {
      scope: 'job',
      complete: false,
      certainty: 'uncertain',
      pending: ['console'],
    };
    let finish!: () => void;
    const gate = new Promise<void>((resolve) => {
      finish = resolve;
    });
    let accepted = false;
    backend.spawnTerminal = async (input) => {
      backend.terminalInput = input;
      await gate;
      accepted = true;
    };
    const context = createManagedIoContext(
      { ...h, limits },
      {
        session: managedHandle,
        isActive: () => true,
        completion: new AbortController().signal,
        onOperation: () => undefined,
      },
    );
    try {
      const run = await broker.run({
        session: managedHandle,
        requestId,
        spec: { kind: 'spawn', program: process.execPath, mode: 'terminal' },
        waitMs: 0,
      });
      if (!run.ok) throw run.error;
      await waitUntil(() => backend.terminalInput !== null);
      const input = backend.terminalInput!;
      const operation = input.claim.operationId;
      expect(statusOf(broker, operation).startedAt).toBeNull();
      const exit = {
        exitCode: 7,
        signal: null,
        atNativeMs: 1010,
        certainty: 'proved' as const,
      };
      input.onTerminalSnapshot(
        terminalSnapshot(input, {
          decision: { cause: 'exited', atNativeMs: 1010, error: null },
          exit,
        }),
      );
      const beforeExit = statusOf(broker, operation);
      input.onExit(exit);
      const beforeAck = statusOf(broker, operation);
      const ready = await context.dispatch(
        'ready',
        { operation },
        new AbortController().signal,
      );
      expect(accepted).toBe(false);
      expect(beforeExit.startedAt).not.toBeNull();
      expect(beforeAck).toMatchObject({
        startedAt: beforeExit.startedAt,
        state: 'draining',
        terminal: 'failed',
        terminalCause: { kind: 'exited', exitCode: 7, signal: null },
      });
      expect(ready).toMatchObject({
        ok: true,
        result: {
          launched: true,
          status: {
            startedAt: beforeExit.startedAt,
            terminalCause: beforeAck.terminalCause,
          },
        },
      });
      finish();
      await new Promise<void>((resolve) => setImmediate(resolve));
      expect(accepted).toBe(true);
      expect(statusOf(broker, operation)).toMatchObject({
        startedAt: beforeExit.startedAt,
        state: 'draining',
        terminal: 'failed',
        terminalCause: beforeAck.terminalCause,
      });
    } finally {
      finish();
      backend.cleanupFacts = backend.releaseFacts = proved;
      await broker.dispose();
      await output.close();
    }
  });

  it.each(['proved', 'uncertain'] as const)(
    'keeps %s raw exit proof separate from accepted spawn completion',
    async (certainty) => {
      const { broker, backend, output } = await harness();
      const proved = backend.releaseFacts;
      backend.cleanupFacts = backend.releaseFacts = {
        scope: 'job',
        complete: false,
        certainty: 'uncertain',
        pending: ['native'],
      };
      let finish!: () => void;
      const gate = new Promise<void>((resolve) => {
        finish = resolve;
      });
      backend.spawn = async (input) => {
        backend.spawnInput = input;
        await gate;
      };
      try {
        const run = await broker.run({
          session: managedHandle,
          requestId,
          spec: spawnSpec(),
          waitMs: 0,
        });
        if (!run.ok) throw run.error;
        await waitUntil(() => backend.spawnInput !== null);
        const operation = run.value.operation.operationId;
        backend.spawnInput!.onExit({
          exitCode: 9,
          signal: null,
          atNativeMs: 1010,
          certainty,
        });
        const beforeAck = statusOf(broker, operation);
        if (certainty === 'proved') expect(beforeAck.startedAt).not.toBeNull();
        else expect(beforeAck.startedAt).toBeNull();
        expect(beforeAck).toMatchObject({
          state: 'draining',
          terminal: certainty === 'proved' ? 'failed' : 'lost',
          terminalCause:
            certainty === 'proved'
              ? { kind: 'exited', exitCode: 9, signal: null }
              : { kind: 'lost', reason: 'unknown' },
        });
        finish();
        await new Promise<void>((resolve) => setImmediate(resolve));
        const afterAck = statusOf(broker, operation);
        expect(afterAck.startedAt).not.toBeNull();
        if (certainty === 'proved')
          expect(afterAck.startedAt).toBe(beforeAck.startedAt);
        expect(afterAck).toMatchObject({
          state: beforeAck.state,
          terminal: beforeAck.terminal,
          terminalCause: beforeAck.terminalCause,
        });
      } finally {
        finish();
        backend.cleanupFacts = backend.releaseFacts = proved;
        await broker.dispose();
        await output.close();
      }
    },
  );

  it('records a late proved terminal launch after a pending spawn refusal without reviving it', async () => {
    const h = await harness();
    const { broker, backend, output } = h;
    backend.caps = { ...backend.caps, terminalProtocol: 1 };
    const proved = backend.releaseFacts;
    backend.cleanupFacts = backend.releaseFacts = {
      scope: 'job',
      complete: false,
      certainty: 'uncertain',
      pending: ['console'],
    };
    const failure: OperationError = {
      code: 'NATIVE_ERROR',
      phase: 'launch',
      message: 'creation is still pending',
      retryable: true,
      certainty: 'uncertain',
    };
    let finish!: () => void;
    const gate = new Promise<void>((resolve) => {
      finish = resolve;
    });
    backend.spawnTerminal = async (input) => {
      backend.terminalInput = input;
      await gate;
      throw failure;
    };
    try {
      const run = await broker.run({
        session: managedHandle,
        requestId,
        spec: { kind: 'spawn', program: process.execPath, mode: 'terminal' },
        waitMs: 0,
      });
      if (!run.ok) throw run.error;
      await waitUntil(() => backend.terminalInput !== null);
      const input = backend.terminalInput!;
      const operation = input.claim.operationId;
      input.onTerminalSnapshot(
        terminalSnapshot(input, {
          launch: { state: 'creating', pid: null, error: null },
          geometry: null,
          console: {
            kind: 'conpty',
            creation: 'pending',
            closeRequested: false,
            closeReturned: false,
          },
        }),
      );
      finish();
      await waitUntil(() => statusOf(broker, operation).terminal !== null);
      const refused = statusOf(broker, operation);
      expect(refused.startedAt).toBeNull();
      expect(refused.terminalCause).toEqual({
        kind: 'launch-failure',
        error: failure,
      });
      input.onTerminalSnapshot(terminalSnapshot(input, { revision: 2 }));
      const launched = statusOf(broker, operation);
      expect(launched.startedAt).not.toBeNull();
      expect(launched).toMatchObject({
        state: 'draining',
        terminal: 'failed',
        terminalCause: refused.terminalCause,
      });
      input.onTerminalSnapshot(terminalSnapshot(input, { revision: 3 }));
      expect(statusOf(broker, operation).startedAt).toBe(launched.startedAt);
    } finally {
      finish();
      backend.cleanupFacts = backend.releaseFacts = proved;
      await broker.dispose();
      await output.close();
    }
  });

  it.each(['failed', 'not-launched'] as const)(
    'does not invent a terminal launch from a %s snapshot or rejected spawn',
    async (state) => {
      const { broker, backend, output } = await harness();
      backend.caps = { ...backend.caps, terminalProtocol: 1 };
      const failure: OperationError = {
        code: 'NATIVE_ERROR',
        phase: 'launch',
        message: 'native launch refused',
        retryable: false,
        certainty: 'proved',
      };
      let finish!: () => void;
      const gate = new Promise<void>((resolve) => {
        finish = resolve;
      });
      backend.spawnTerminal = async (input) => {
        backend.terminalInput = input;
        await gate;
        throw failure;
      };
      try {
        const run = await broker.run({
          session: managedHandle,
          requestId,
          spec: { kind: 'spawn', program: process.execPath, mode: 'terminal' },
          waitMs: 0,
        });
        if (!run.ok) throw run.error;
        await waitUntil(() => backend.terminalInput !== null);
        const input = backend.terminalInput!;
        input.onTerminalSnapshot(
          terminalSnapshot(input, {
            launch: {
              state,
              pid: null,
              error: state === 'failed' ? failure : null,
            },
            geometry: null,
            console: {
              kind: 'conpty',
              creation: 'failed',
              closeRequested: false,
              closeReturned: false,
            },
            decision: { cause: 'failed', atNativeMs: 1010, error: failure },
            failure,
          }),
        );
        expect(statusOf(broker, input.claim.operationId)).toMatchObject({
          startedAt: null,
          terminal: 'failed',
          terminalCause: { error: failure },
        });
        finish();
        await new Promise<void>((resolve) => setImmediate(resolve));
        expect(statusOf(broker, input.claim.operationId).startedAt).toBeNull();
      } finally {
        finish();
        await broker.dispose();
        await output.close();
      }
    },
  );

  it('preserves the allocated terminal pair while refused capture preparation awaits native release', async () => {
    const { broker, backend, registry, output } = await harness({
      limitOverrides: {
        bytes: {
          queuedPerStream: 262_144,
          queuedPerSession: 262_144,
          queuedGlobal: 262_144,
        },
      },
    });
    backend.caps = { ...backend.caps, terminalProtocol: 1 };
    const allocate = backend.allocateTerminalStreams.bind(backend);
    let allocationEntered = false;
    let allocated: TerminalStreamAllocation | null = null;
    let finishAllocation!: () => void;
    const allocationGate = new Promise<void>((resolve) => {
      finishAllocation = resolve;
    });
    backend.allocateTerminalStreams = async (claim, config) => {
      allocationEntered = true;
      await allocationGate;
      allocated = await allocate(claim, config);
      return allocated;
    };
    let releaseEntered = false;
    let finishRelease!: () => void;
    const releaseGate = new Promise<void>((resolve) => {
      finishRelease = resolve;
    });
    backend.release = async () => {
      releaseEntered = true;
      await releaseGate;
      return backend.releaseFacts;
    };
    try {
      const run = await broker.run({
        session: managedHandle,
        requestId,
        spec: { kind: 'spawn', program: process.execPath, mode: 'terminal' },
        waitMs: 0,
      });
      if (!run.ok) throw run.error;
      const operation = run.value.operation.operationId;
      await waitUntil(() => allocationEntered);
      expect(statusOf(broker, operation).streams).toEqual([]);
      finishAllocation();
      await waitUntil(() => releaseEntered);
      const known = allocated!;
      const pending = statusOf(broker, operation);
      expect(pending.streams.map((item) => item.stream)).toEqual([
        known.output,
        known.input,
      ]);
      expect(pending.streams[0]).toMatchObject({
        counters: {
          accepted: 0,
          written: 0,
          peerRead: null,
          retained: 0,
          discarded: 0,
        },
        finalOffset: null,
        outputComplete: false,
        artifact: null,
      });
      expect(registry.last()?.rolledBack).toBe(false);
      expect(backend.terminalInput).toBeNull();
      expect(
        await broker.resize({
          session: managedHandle,
          operation,
          cols: 80,
          rows: 24,
        }),
      ).toMatchObject({ ok: false, error: { code: 'STREAM_UNBOUND' } });
      finishRelease();
      await waitUntil(() => registry.last()?.rolledBack === true);
      expect(statusOf(broker, operation).secondaryErrors).toEqual(
        expect.arrayContaining([
          expect.objectContaining({ code: 'CAPACITY_EXCEEDED' }),
        ]),
      );
    } finally {
      finishAllocation();
      finishRelease();
      await broker.dispose();
      await output.close();
    }
  });

  it('keeps capacity owned through a borrowed write despite native cleanup proof', async () => {
    const { broker, backend, registry, output } = await harness();
    backend.caps = { ...backend.caps, terminalProtocol: 1 };
    let finish!: (outcome: WriteOutcome) => void;
    let entered = false;
    backend.write = async () => {
      entered = true;
      return new Promise((resolve) => {
        finish = resolve;
      });
    };
    try {
      const run = await broker.run({
        session: managedHandle,
        requestId,
        spec: { kind: 'spawn', program: process.execPath, mode: 'terminal' },
        waitMs: 50,
      });
      if (!run.ok) throw run.error;
      await waitUntil(() => backend.terminalInput !== null);
      const input = backend.terminalInput!;
      const writing = broker.write({
        session: managedHandle,
        selector: {
          operation: input.claim.operationId,
          streamNumber: input.streams.input.streamNumber,
          direction: 'in',
        },
        writeId: 'borrowed',
        offset: 0,
        bytes: Buffer.from('abc'),
      });
      await waitUntil(() => entered);
      input.onProducerEnd(input.streams.output.streamNumber, {
        kind: 'eof',
        finalOffset: 0,
      });
      await broker.cancel({
        session: managedHandle,
        operation: input.claim.operationId,
      });
      await waitUntil(() => backend.releaseCalls > 0);
      expect(registry.last()?.released).toBe(false);
      finish({
        kind: 'accepted',
        acceptedBytes: 3,
        nextOffset: 3,
        writtenBytes: 3,
        continued: false,
      });
      await writing;
      await waitUntil(() => registry.last()?.released === true);
      expect(statusOf(broker, input.claim.operationId).terminal).toBe(
        'cancelled',
      );
    } finally {
      await broker.dispose();
      await output.close();
    }
  });

  it('retains a held terminal allocation through cancellation and releases its exact claim before rollback', async () => {
    const { broker, backend, registry, output } = await harness();
    backend.caps = { ...backend.caps, terminalProtocol: 1 };
    const allocate = backend.allocateTerminalStreams.bind(backend);
    let finish!: () => void;
    const gate = new Promise<void>((resolve) => {
      finish = resolve;
    });
    let entered = false;
    backend.allocateTerminalStreams = async (claim, config) => {
      entered = true;
      await gate;
      return allocate(claim, config);
    };
    try {
      const run = await broker.run({
        session: managedHandle,
        requestId,
        spec: { kind: 'spawn', program: process.execPath, mode: 'terminal' },
        waitMs: 0,
      });
      if (!run.ok) throw run.error;
      await waitUntil(() => entered);
      await broker.cancel({
        session: managedHandle,
        operation: run.value.operation.operationId,
      });
      expect(registry.last()?.rolledBack).toBe(false);
      finish();
      await waitUntil(() => registry.last()?.rolledBack === true);
      expect(backend.terminalInput).toBeNull();
      expect(backend.releaseCalls).toBe(1);
      expect(registry.lastResources).toEqual({
        processes: 1,
        streams: 2,
        ptys: 1,
      });
    } finally {
      finish();
      await broker.dispose();
      await output.close();
    }
  });
  it('requires the exact terminal methods before admission and validates geometry before closing', async () => {
    const { broker, backend, registry, output } = await harness();
    backend.caps = { ...backend.caps, terminalProtocol: 1 };
    Object.defineProperty(backend, 'spawnTerminal', { value: undefined });
    try {
      const spec: Extract<IoSpec, { kind: 'spawn' }> = {
        kind: 'spawn',
        program: process.execPath,
        mode: 'terminal',
      };
      expect(
        await broker.run({ session: managedHandle, requestId, spec }),
      ).toMatchObject({
        ok: false,
        error: { code: 'CAPABILITY_UNAVAILABLE', capability: 'io.terminal' },
      });
      expect(registry.captures).toBe(0);
      await broker.dispose();
      expect(
        await broker.run({
          session: managedHandle,
          requestId,
          spec: { ...spec, terminal: { cols: 0, rows: 24 } },
        }),
      ).toMatchObject({ ok: false, error: { code: 'ARGUMENT_INVALID' } });
    } finally {
      await broker.dispose();
      await output.close();
    }
  });

  it('launches the resolved terminal shell config and explains geometry without allocating', async () => {
    const { broker, backend, registry, output } = await harness({
      shell: true,
    });
    backend.caps = { ...backend.caps, terminalProtocol: 1, byteSpawn: false };
    try {
      const spec: Extract<IoSpec, { kind: 'shell' }> = {
        kind: 'shell',
        engine: 'pwsh',
        script: 'Write-Output terminal',
        mode: 'terminal',
        interactive: true,
      };
      const explained = await broker.explain({ session: managedHandle, spec });
      expect(explained).toMatchObject({
        ok: true,
        value: {
          mode: 'terminal',
          stdin: 'pipe',
          terminal: { cols: 80, rows: 24 },
          demand: {
            processes: 1,
            streams: 2,
            ptys: 1,
            ptyLanes: 2,
            blockingSlots: 2,
          },
        },
      });
      expect(registry.captures).toBe(0);
      expect(backend.allocations).toBe(0);
      const run = await broker.run({
        session: managedHandle,
        requestId,
        spec,
        waitMs: 50,
      });
      if (!run.ok) throw run.error;
      await waitUntil(() => backend.terminalInput !== null);
      expect(backend.spawnInput).toBeNull();
      const input = backend.terminalInput!;
      expect(input.config).toMatchObject({
        program: process.execPath,
        stdin: 'pipe',
        terminal: { cols: 80, rows: 24 },
      });
      expect(input.config.argv).toContain('-File');
      expect(statusOf(broker, input.claim.operationId).resolved).toMatchObject({
        engine: 'pwsh',
        interactive: true,
      });
    } finally {
      await broker.dispose();
      await output.close();
    }
  });

  it('does not turn uncertain input acceptance into a zero close frontier', async () => {
    const { broker, backend, output } = await harness();
    backend.caps = { ...backend.caps, terminalProtocol: 1 };
    backend.write = async () => {
      throw {
        code: 'NATIVE_ERROR',
        phase: 'write',
        message: 'write reply unavailable',
        retryable: false,
        certainty: 'uncertain',
      };
    };
    let closes = 0;
    backend.closeTerminal = async () => {
      closes++;
      return {
        closed: true,
        closedDirections: ['in', 'out'],
        disposition: 'drained',
        discarded: [],
        pendingCleanup: [],
      };
    };
    try {
      const run = await broker.run({
        session: managedHandle,
        requestId,
        spec: { kind: 'spawn', program: process.execPath, mode: 'terminal' },
        waitMs: 50,
      });
      if (!run.ok) throw run.error;
      await waitUntil(() => backend.terminalInput !== null);
      const input = backend.terminalInput!;
      const selector = {
        operation: input.claim.operationId,
        streamNumber: input.streams.input.streamNumber,
        direction: 'in' as const,
      };
      expect(
        await broker.write({
          session: managedHandle,
          selector,
          writeId: 'uncertain',
          offset: 0,
          bytes: Buffer.from('abc'),
        }),
      ).toMatchObject({ ok: false });
      expect(
        await broker.closeTerminal({ session: managedHandle, selector }),
      ).toMatchObject({ ok: false, error: { certainty: 'uncertain' } });
      expect(
        await broker.closeStdin({
          session: managedHandle,
          selector,
          finalOffset: 0,
        }),
      ).toMatchObject({ ok: false, error: { certainty: 'uncertain' } });
      expect(closes).toBe(0);
    } finally {
      await broker.dispose();
      await output.close();
    }
  });
  it('does not freeze a close identity while input acceptance is pending, then closes the settled prefix', async () => {
    const { broker, backend, output } = await harness();
    backend.caps = { ...backend.caps, terminalProtocol: 1 };
    let finish!: (outcome: WriteOutcome) => void;
    let entered = false;
    backend.write = async () => {
      entered = true;
      return new Promise((resolve) => {
        finish = resolve;
      });
    };
    const closes: Array<import('./terminal-contract.js').TerminalCloseInput> =
      [];
    backend.closeTerminal = async (input) => {
      closes.push(input);
      return {
        closed: false,
        closedDirections: [],
        disposition: 'drained',
        discarded: [],
        pendingCleanup: ['input'],
      };
    };
    try {
      const run = await broker.run({
        session: managedHandle,
        requestId,
        spec: { kind: 'spawn', program: process.execPath, mode: 'terminal' },
        waitMs: 50,
      });
      if (!run.ok) throw run.error;
      await waitUntil(() => backend.terminalInput !== null);
      const input = backend.terminalInput!;
      const selector = {
        operation: input.claim.operationId,
        streamNumber: input.streams.input.streamNumber,
        direction: 'in' as const,
      };
      const writing = broker.write({
        session: managedHandle,
        selector,
        writeId: 'held',
        offset: 0,
        bytes: Buffer.from('abc'),
      });
      await waitUntil(() => entered);
      expect(
        await broker.closeTerminal({
          session: managedHandle,
          selector,
          drainDeadlineMs: 20,
        }),
      ).toMatchObject({
        ok: false,
        error: { code: 'REQUEST_CONFLICT', retryable: true },
      });
      expect(
        await broker.closeStdin({
          session: managedHandle,
          selector,
          finalOffset: 0,
        }),
      ).toMatchObject({
        ok: false,
        error: { code: 'REQUEST_CONFLICT', retryable: true },
      });
      expect(closes).toHaveLength(0);
      finish({
        kind: 'accepted',
        acceptedBytes: 3,
        nextOffset: 3,
        writtenBytes: 3,
        continued: false,
      });
      expect(await writing).toMatchObject({
        ok: true,
        value: { acceptedBytes: 3 },
      });
      backend.advance(100);
      await broker.closeTerminal({
        session: managedHandle,
        selector,
        drainDeadlineMs: 20,
      });
      expect(closes).toHaveLength(1);
      expect(closes[0]).toMatchObject({
        finalOffset: 3,
        drainDeadlineNativeMs: 1120,
      });
    } finally {
      await broker.dispose();
      await output.close();
    }
  });
  it.each(['closed', { file: 'input.bin' }] as const)(
    'keeps native-owned %j input unwriteable and projects actual native counts',
    async (stdin) => {
      const { broker, backend, registry, output } = await harness();
      backend.caps = { ...backend.caps, terminalProtocol: 1 };
      try {
        const run = await broker.run({
          session: managedHandle,
          requestId,
          spec: {
            kind: 'spawn',
            program: process.execPath,
            mode: 'terminal',
            stdin,
          },
          waitMs: 50,
        });
        if (!run.ok) throw run.error;
        await waitUntil(() => backend.terminalInput !== null);
        const input = backend.terminalInput!;
        if (typeof stdin === 'object')
          expect(input.config.stdin).toEqual({
            file: join(registry.captureCwd, 'input.bin'),
          });
        const selector = {
          operation: input.claim.operationId,
          streamNumber: input.streams.input.streamNumber,
          direction: 'in' as const,
        };
        expect(
          await broker.write({
            session: managedHandle,
            selector,
            writeId: 'no-file-write',
            offset: 0,
            bytes: Buffer.from('x'),
          }),
        ).toMatchObject({ ok: false, error: { code: 'STREAM_CLOSED' } });
        expect(
          await broker.closeStdin({
            session: managedHandle,
            selector,
            finalOffset: 0,
          }),
        ).toMatchObject({ ok: false, error: { code: 'STREAM_CLOSED' } });
        const count = typeof stdin === 'object' ? 3 : 0;
        const snapshot = terminalSnapshot(input);
        input.onTerminalSnapshot({
          ...snapshot,
          input: {
            ...snapshot.input,
            counters: {
              accepted: count,
              written: count,
              peerRead: null,
              retained: 0,
              discarded: 0,
            },
            fence: { finalOffset: count, fence: 'applied' },
            closed: true,
          },
        });
        expect(
          statusOf(broker, input.claim.operationId).streams.find(
            (item) => item.stream.direction === 'in',
          ),
        ).toMatchObject({
          counters: { accepted: count, written: count },
          finalOffset: count,
          outputComplete: true,
        });
        expect(backend.writes).toEqual([]);
      } finally {
        await broker.dispose();
        await output.close();
      }
    },
  );

  it('publishes late POSIX terminal force without inventing an earlier cleanup instant', async () => {
    const { broker, backend, output } = await harness();
    backend.caps = {
      ...backend.caps,
      terminalProtocol: 1,
      ownership: 'process-group',
    };
    backend.releaseFacts = {
      scope: 'process-group',
      complete: false,
      certainty: 'uncertain',
      pending: ['terminal'],
    };
    try {
      const run = await broker.run({
        session: managedHandle,
        requestId,
        spec: { kind: 'spawn', program: process.execPath, mode: 'terminal' },
        waitMs: 0,
      });
      if (!run.ok) throw run.error;
      await waitUntil(() => backend.terminalInput !== null);
      const input = backend.terminalInput!;
      const operation = input.claim.operationId;
      expect(
        await broker.cancel({ session: managedHandle, operation }),
      ).toMatchObject({ ok: true });
      const early = {
        scope: 'process-group',
        complete: true,
        certainty: 'proved',
        pending: [],
        escalation: {
          gracefulAction: 'interrupt',
          gracefulDetail: null,
          requestedAtNativeMs: 1_100,
          inputClosedAtNativeMs: 1_100,
          discardedBytes: 0,
          forcedAtNativeMs: 0,
          forcedScope: null,
          cleanupCompletedAtNativeMs: 0,
        },
      } as const;
      input.onCleanup({ ...early, pending: [] });
      const before = statusOf(broker, operation);
      expect(before).toMatchObject({
        terminal: 'cancelled',
        milestones: { processExitAt: null },
        terminalCause: {
          escalation: { forcedAt: null, cleanupCompletedAt: null },
        },
      });
      input.onCleanup({
        ...early,
        pending: [],
        escalation: {
          ...early.escalation,
          forcedAtNativeMs: 3_100,
          forcedScope: 'process-group',
          cleanupCompletedAtNativeMs: 3_101,
        },
      });
      const after = statusOf(broker, operation);
      expect(after.version).toBeGreaterThan(before.version);
      expect(after).toMatchObject({
        terminalCause: {
          escalation: {
            forcedAt: expect.any(String),
            forcedScope: 'process-group',
            cleanupCompletedAt: expect.any(String),
          },
        },
      });
    } finally {
      backend.releaseFacts = backend.cleanupFacts;
      await broker.dispose();
      await output.close();
    }
  });

  it('keeps the first native deadline when a real zero exit and cleanup arrive later', async () => {
    const { broker, backend, output } = await harness();
    backend.caps = { ...backend.caps, terminalProtocol: 1 };
    try {
      const run = await broker.run({
        session: managedHandle,
        requestId,
        spec: {
          kind: 'spawn',
          program: process.execPath,
          mode: 'terminal',
          deadlineMs: 50,
        },
        waitMs: 50,
      });
      if (!run.ok) throw run.error;
      await waitUntil(() => backend.terminalInput !== null);
      const input = backend.terminalInput!;
      input.onTerminalSnapshot(
        terminalSnapshot(input, {
          decision: { cause: 'deadline', atNativeMs: 1050, error: null },
          deadline: { deadlineNativeMs: 1050, atNativeMs: 1050 },
        }),
      );
      input.onProducerEnd(input.streams.output.streamNumber, {
        kind: 'eof',
        finalOffset: 0,
      });
      input.onExit({
        exitCode: 0,
        signal: null,
        atNativeMs: 1051,
        certainty: 'proved',
      });
      input.onCleanup(backend.cleanupFacts);
      expect(statusOf(broker, input.claim.operationId)).toMatchObject({
        terminal: 'timed_out',
        terminalCause: { kind: 'deadline' },
      });
      expect(
        await broker.extendDeadline({
          session: managedHandle,
          operation: input.claim.operationId,
          totalMsFromAdmission: 500,
        }),
      ).toMatchObject({
        ok: false,
        error: { code: 'DEADLINE_EXTENSION_REFUSED' },
      });
    } finally {
      await broker.dispose();
      await output.close();
    }
  });

  it('waits for actual output and cleanup proof after a native zero exit, with no stderr', async () => {
    const { broker, backend, registry, output } = await harness();
    backend.caps = { ...backend.caps, terminalProtocol: 1 };
    backend.cleanupFacts = {
      scope: 'job',
      complete: false,
      certainty: 'proved',
      pending: ['console'],
    };
    backend.releaseFacts = backend.cleanupFacts;
    try {
      const run = await broker.run({
        session: managedHandle,
        requestId,
        spec: {
          kind: 'spawn',
          program: process.execPath,
          mode: 'terminal',
          stdin: 'closed',
        },
        waitMs: 50,
      });
      if (!run.ok) throw run.error;
      await waitUntil(() => backend.terminalInput !== null);
      const input = backend.terminalInput!;
      const exit = {
        exitCode: 0,
        signal: null,
        atNativeMs: 1010,
        certainty: 'proved' as const,
      };
      input.onTerminalSnapshot(
        terminalSnapshot(input, {
          decision: { cause: 'exited', atNativeMs: 1010, error: null },
          exit,
        }),
      );
      input.onExit(exit);
      expect(statusOf(broker, input.claim.operationId).terminal).toBeNull();
      await broker.cancel({
        session: managedHandle,
        operation: input.claim.operationId,
      });
      expect(statusOf(broker, input.claim.operationId).terminal).toBeNull();
      await input.onOutput(input.streams.output.streamNumber, {
        offset: 0,
        bytes: Buffer.from('done'),
        observation: null,
      });
      input.onProducerEnd(input.streams.output.streamNumber, {
        kind: 'eof',
        finalOffset: 4,
      });
      await new Promise((resolve) => setTimeout(resolve, 15));
      expect(statusOf(broker, input.claim.operationId).terminal).toBeNull();
      backend.cleanupFacts = {
        scope: 'job',
        complete: true,
        certainty: 'proved',
        pending: [],
      };
      backend.releaseFacts = backend.cleanupFacts;
      input.onCleanup(backend.cleanupFacts);
      await waitUntil(
        () =>
          statusOf(broker, input.claim.operationId).terminal === 'succeeded',
      );
      expect(statusOf(broker, input.claim.operationId).streams).toHaveLength(2);
      expect(registry.lastResources).toMatchObject({ streams: 2, ptys: 1 });
    } finally {
      await broker.dispose();
      await output.close();
    }
  });
  it('admits one PTY with two real streams and one capture plus Q/W/1 buffers, without byte capability', async () => {
    let prepared: Parameters<OutputStore['prepare']> | null = null;
    const { broker, backend, registry, output } = await harness({
      wrapStore: (store) => {
        const prepare = store.prepare.bind(store);
        store.prepare = (...args) => {
          prepared = args;
          return prepare(...args);
        };
        return store;
      },
    });
    backend.caps = { ...backend.caps, byteSpawn: false, terminalProtocol: 1 };
    try {
      const spec: Extract<IoSpec, { kind: 'spawn' }> = {
        kind: 'spawn',
        program: process.execPath,
        mode: 'terminal',
      };
      const run = await broker.run({
        session: managedHandle,
        requestId,
        spec,
        waitMs: 50,
      });
      if (!run.ok) throw run.error;
      await waitUntil(() => backend.terminalInput !== null);
      const input = backend.terminalInput!;
      expect(backend.spawnInput).toBeNull();
      expect(registry.lastResources).toMatchObject({
        processes: 1,
        streams: 2,
        ptys: 1,
      });
      expect(input.config).toMatchObject({
        stdin: 'pipe',
        terminal: { cols: 80, rows: 24 },
      });
      expect(prepared![0]).toHaveLength(1);
      expect(prepared![0][0]!.origin).toMatchObject({ name: 'terminal' });
      expect(prepared![1]).toEqual({
        internalBuffers: {
          perBufferBytes: [
            limits.bytes.queuedPerStream,
            Math.min(
              limits.bytes.ioWriteMaxBytes,
              limits.bytes.dataChunk,
              DATA_FRAME_MAX,
            ),
            1,
          ],
        },
      });
      expect(
        statusOf(broker, input.claim.operationId)
          .streams.map((item) => item.stream.kind)
          .sort(),
      ).toEqual(['terminal-input', 'terminal-output']);
      await input.onOutput(input.streams.output.streamNumber, {
        offset: 0,
        bytes: Buffer.from('visible'),
        observation: null,
      });
      const read = await broker.read({
        session: managedHandle,
        selector: {
          operation: input.claim.operationId,
          streamNumber: input.streams.output.streamNumber,
          direction: 'out',
        },
        cursor: 0,
        maxBytes: 32,
        decoder: 'utf-8',
      });
      expect(read).toMatchObject({
        ok: true,
        value: { data: 'visible', cursor: 7 },
      });
      const write = await broker.write({
        session: managedHandle,
        selector: {
          operation: input.claim.operationId,
          streamNumber: input.streams.input.streamNumber,
          direction: 'in',
        },
        writeId: 'terminal-write',
        offset: 0,
        bytes: Buffer.from('in'),
      });
      expect(write).toMatchObject({
        ok: true,
        value: { acceptedBytes: 2, nextOffset: 2 },
      });
      backend.caps = {
        ...backend.caps,
        terminalProtocol: undefined,
      } as typeof backend.caps;
      expect(
        (
          await broker.run({
            session: managedHandle,
            requestId,
            spec,
            waitMs: 0,
          })
        ).ok,
      ).toBe(true);
      expect(backend.allocations).toBe(1);
    } finally {
      await broker.dispose();
      await output.close();
    }
  });
  it('normalizes terminal mode before the stdin default and captures file input once', () => {
    const normalize = (spec: Extract<IoSpec, { kind: 'spawn' }>) =>
      normalizeSpawn({
        owner,
        requestId,
        configVersion: 1,
        captureCwd: process.cwd(),
        captureEnv: {},
        limits,
        spec,
      });
    const terminal = normalize({
      kind: 'spawn',
      program: process.execPath,
      mode: 'terminal',
    });
    expect(terminal).toMatchObject({
      ok: true,
      value: { stdin: 'pipe', terminal: { cols: 80, rows: 24 } },
    });
    const bytes = normalize({
      kind: 'spawn',
      program: process.execPath,
      mode: 'bytes',
    });
    expect(bytes).toMatchObject({ ok: true, value: { stdin: 'closed' } });
    const file = normalize({
      kind: 'spawn',
      program: process.execPath,
      mode: 'terminal',
      stdin: { file: 'input.bin' },
      terminal: { cols: 1, rows: 1000 },
    });
    expect(file).toMatchObject({
      ok: true,
      value: {
        stdin: { file: join(process.cwd(), 'input.bin') },
        terminal: { cols: 1, rows: 1000 },
      },
    });
    for (const geometry of [
      { cols: 0, rows: 24 },
      { cols: 80, rows: 1001 },
      { cols: 1.5, rows: 24 },
    ]) {
      expect(
        normalize({
          kind: 'spawn',
          program: process.execPath,
          mode: 'terminal',
          terminal: geometry,
        }),
      ).toMatchObject({ ok: false, error: { code: 'ARGUMENT_INVALID' } });
    }
  });
  // D5: JSON.stringify emits an unpaired surrogate as its own escape, which the
  // native worker's parser refuses as malformed JSON, so the connection drops
  // instead of the request failing. The launch token is refused here instead.
  it('refuses an unpaired surrogate in every launch token before dispatch', async () => {
    const lone = 'a\ud800b';
    const normalize = (spec: Extract<IoSpec, { kind: 'spawn' }>) =>
      normalizeSpawn({
        owner,
        requestId,
        configVersion: 1,
        captureCwd: process.cwd(),
        captureEnv: {},
        limits,
        spec,
      });
    const refused = (spec: Extract<IoSpec, { kind: 'spawn' }>) =>
      expect(normalize(spec)).toMatchObject({
        ok: false,
        error: { code: 'PATH_UNSUPPORTED_NAME', phase: 'launch' },
      });
    refused({ kind: 'spawn', program: lone, mode: 'bytes' });
    refused({
      kind: 'spawn',
      program: process.execPath,
      args: [lone],
      mode: 'bytes',
    });
    refused({
      kind: 'spawn',
      program: process.execPath,
      cwd: lone,
      mode: 'bytes',
    });
    refused({
      kind: 'spawn',
      program: process.execPath,
      env: { NAME: lone },
      mode: 'bytes',
    });
    refused({
      kind: 'spawn',
      program: process.execPath,
      env: { [lone]: 'x' },
      mode: 'bytes',
    });
    expect(
      normalize({
        kind: 'spawn',
        program: process.execPath,
        args: ['\ud83d\ude00'],
        mode: 'bytes',
      }),
    ).toMatchObject({ ok: true });

    const { broker, backend, output } = await harness();
    try {
      const run = await broker.run({
        session: managedHandle,
        requestId,
        spec: {
          kind: 'spawn',
          program: process.execPath,
          args: [lone],
          mode: 'bytes',
        },
        waitMs: 50,
      });
      expect(run.ok).toBe(false);
      if (!run.ok)
        expect(run.error).toMatchObject({
          code: 'PATH_UNSUPPORTED_NAME',
          phase: 'launch',
        });
      expect(backend.spawnInput).toBeNull();
    } finally {
      await broker.dispose();
      await output.close();
    }
  });
  it('retains close bounds, checks explicit lane identity and returns actual pending geometry', async () => {
    const { broker, backend, output } = await harness();
    backend.caps = { ...backend.caps, terminalProtocol: 1 };
    const closes: Array<import('./terminal-contract.js').TerminalCloseInput> =
      [];
    backend.closeTerminal = async (input) => {
      closes.push(input);
      return {
        closed: false,
        closedDirections: [],
        disposition: 'drained',
        discarded: [],
        pendingCleanup: ['console'],
      };
    };
    backend.resizeTerminal = async () => ({
      cols: 80,
      rows: 24,
      applied: false,
    });
    try {
      const run = await broker.run({
        session: managedHandle,
        requestId,
        spec: { kind: 'spawn', program: process.execPath, mode: 'terminal' },
        waitMs: 50,
      });
      if (!run.ok) throw run.error;
      await waitUntil(() => backend.terminalInput !== null);
      const terminal = backend.terminalInput!;
      const selector = {
        operation: terminal.claim.operationId,
        streamNumber: terminal.streams.output.streamNumber,
        direction: 'out' as const,
      };
      expect(
        await broker.resize({
          session: managedHandle,
          operation: terminal.claim.operationId,
          cols: 120,
          rows: 40,
        }),
      ).toEqual({ ok: true, value: { cols: 80, rows: 24, applied: false } });
      expect(
        await broker.closeTerminal({
          session: managedHandle,
          selector,
          direction: 'in',
        }),
      ).toMatchObject({ ok: false, error: { code: 'STREAM_UNBOUND' } });
      expect(closes).toHaveLength(0);
      const first = await broker.closeTerminal({
        session: managedHandle,
        selector,
        drainDeadlineMs: 20,
      });
      expect(first).toMatchObject({
        ok: true,
        value: { closed: false, pendingCleanup: ['console'] },
      });
      backend.advance(100);
      await broker.closeTerminal({
        session: managedHandle,
        selector,
        drainDeadlineMs: 500,
      });
      expect(closes).toHaveLength(2);
      expect(closes.map((item) => item.drainDeadlineNativeMs)).toEqual([
        1020, 1020,
      ]);
      expect(closes[0]).toMatchObject({ finalOffset: 0 });
      expect(closes[0]).not.toHaveProperty('direction');
      expect(statusOf(broker, terminal.claim.operationId).terminal).toBeNull();
    } finally {
      await broker.dispose();
      await output.close();
    }
  });
});

const consumerSpec = (count = 2): Extract<IoSpec, { kind: 'pipeline' }> => ({
  kind: 'pipeline',
  stages: Array.from({ length: count }, () => ({ program: process.execPath })),
  completion: 'consumer',
  stdin: 'closed',
  output: { capture: 'discard' },
});

function reportConsumerCut(
  graph: PipelineSpawnInput,
): PipelineRetirementDecision {
  graph.onStageExit({
    stageIndex: 1,
    exitCode: 0,
    signal: null,
    atNativeMs: 1_015,
    certainty: 'proved',
    terminated: false,
  });
  graph.onConsumerFact!({
    kind: 'consumer-closure',
    operationId: graph.claim.operationId,
    edgeIndex: 0,
    closure: 'write-refused',
    atNativeMs: 1_018,
    readPrefix: 10,
    writtenPrefix: 8,
  });
  const decision: PipelineRetirementDecision = {
    kind: 'retirement',
    operationId: graph.claim.operationId,
    sequence: 1,
    cutConsumerStageIndex: 1,
    edgeIndex: 0,
    reason: 'consumer-success',
    affectedPrefix: [0],
    targets: [{ stageIndex: 0, root: 'live' }],
    atNativeMs: 1_020,
    consumerExit: { exitCode: 0, atNativeMs: 1_015, certainty: 'proved' },
  };
  graph.onConsumerFact!(decision);
  return decision;
}

describe('consumer pipeline broker integration', () => {
  it('preserves natural terminal success with exact closed-edge discard and no invented retirement', async () => {
    const { broker, backend, output } = await harness({
      limitOverrides: { cancellation: { cleanupObjectiveMs: 30 } },
    });
    backend.caps = {
      ...backend.caps,
      pipeline: true,
      pipelineConsumerRelay: 1,
    };
    try {
      const result = await broker.run({
        session: managedHandle,
        requestId,
        spec: consumerSpec(),
        waitMs: 50,
      });
      if (!result.ok) throw result.error;
      await waitUntil(() => backend.pipelineInput !== null);
      const graph = backend.pipelineInput!;
      for (const stageIndex of [0, 1])
        graph.onStageExit({
          stageIndex,
          exitCode: 0,
          signal: null,
          atNativeMs: 1020 + stageIndex,
          certainty: 'proved',
          terminated: false,
        });
      graph.onConsumerFact!({
        kind: 'consumer-closure',
        operationId: graph.claim.operationId,
        edgeIndex: 0,
        closure: 'write-refused',
        atNativeMs: 1022,
        readPrefix: 10,
        writtenPrefix: 8,
      });
      graph.onConsumerFact!({
        kind: 'relay-settlement',
        operationId: graph.claim.operationId,
        edgeIndex: 0,
        atNativeMs: 1024,
        state: 'settled',
        readPrefix: 10,
        writtenPrefix: 8,
        retainedBytes: 0,
        discarded: [{ from: 8, to: 10 }],
        error: null,
      });
      for (const stream of [
        graph.streams.exposed.stdout,
        ...graph.streams.exposed.stderr.map((item) => item.stream),
      ])
        graph.onProducerEnd(stream.streamNumber, {
          kind: 'eof',
          finalOffset: 0,
        });
      graph.onExit({
        exitCode: 0,
        signal: null,
        atNativeMs: 1021,
        certainty: 'proved',
      });
      await waitUntil(
        () => statusOf(broker, graph.claim.operationId).terminal !== null,
      );
      const status = statusOf(broker, graph.claim.operationId);
      expect(status.terminal).toBe('succeeded');
      expect(status.retirements).toEqual([]);
      expect(status.stages.map((stage) => stage.exitCode)).toEqual([0, 0]);
      expect(
        status.stages.every((stage) => stage.retirement === undefined),
      ).toBe(true);
    } finally {
      await broker.dispose();
      await output.close();
    }
  });

  it.each([1_020, 1_024])(
    'retires a managed live target proved dead by a signal settled at %i',
    async (settledAt) => {
      const { broker, backend, output } = await harness({
        limitOverrides: { cancellation: { cleanupObjectiveMs: 30 } },
      });
      backend.caps = {
        ...backend.caps,
        pipeline: true,
        pipelineConsumerRelay: 1,
      };
      try {
        const result = await broker.run({
          session: managedHandle,
          requestId,
          spec: consumerSpec(),
          waitMs: 50,
        });
        if (!result.ok) throw result.error;
        await waitUntil(() => backend.pipelineInput !== null);
        const graph = backend.pipelineInput!;
        reportConsumerCut(graph);
        // A POSIX stop kills the retired root; its own raw exit is a proved
        // signal death that the retirement, not the graph, explains.
        graph.onStageExit({
          stageIndex: 0,
          exitCode: null,
          signal: 'SIGKILL',
          atNativeMs: 1_021,
          certainty: 'proved',
          terminated: false,
        });
        for (const stream of [
          graph.streams.exposed.stdout,
          ...graph.streams.exposed.stderr.map((item) => item.stream),
        ])
          graph.onProducerEnd(stream.streamNumber, {
            kind: 'eof',
            finalOffset: 0,
          });
        graph.onExit({
          exitCode: 0,
          signal: null,
          atNativeMs: 1_015,
          certainty: 'proved',
        });
        graph.onConsumerFact!({
          kind: 'retirement-stop',
          operationId: graph.claim.operationId,
          decisionSequence: 1,
          stageIndex: 0,
          scope: 'stage-job',
          method: 'terminate-job',
          revision: 2,
          status: 'completed',
          error: null,
          atNativeMs: 1_022,
        });
        graph.onConsumerFact!({
          kind: 'relay-settlement',
          operationId: graph.claim.operationId,
          edgeIndex: 0,
          atNativeMs: settledAt,
          state: 'settled',
          readPrefix: 10,
          writtenPrefix: 8,
          retainedBytes: 0,
          discarded: [{ from: 8, to: 10 }],
          error: null,
        });
        await waitUntil(
          () => statusOf(broker, graph.claim.operationId).terminal !== null,
        );
        const status = statusOf(broker, graph.claim.operationId);
        expect(status.terminal).toBe('succeeded');
        expect(status.stages[0]).toMatchObject({
          exitCode: null,
          signal: 'SIGKILL',
          retirement: { status: 'retired', stop: { status: 'completed' } },
        });
        expect(status.stages[1]).toMatchObject({ exitCode: 0 });
      } finally {
        await broker.dispose();
        await output.close();
      }
    },
  );

  it.each([
    {
      outcome: 'a buffered native completion after host settlement',
      requested: true,
      controlLost: true,
      recovered: true,
    },
    { outcome: 'native completion', requested: true, controlLost: false },
    {
      outcome: 'control loss after a request',
      requested: true,
      controlLost: true,
    },
    {
      outcome: 'control loss before a stop report',
      requested: false,
      controlLost: true,
    },
  ])(
    'settles failed terminal retirement after $outcome',
    async ({ requested, controlLost, recovered }) => {
      const { broker, backend, output, admission } = await harness({
        limitOverrides: { cancellation: { cleanupObjectiveMs: 30 } },
      });
      backend.caps = {
        ...backend.caps,
        pipeline: true,
        pipelineConsumerRelay: 1,
      };
      try {
        const result = await broker.run({
          session: managedHandle,
          requestId,
          spec: consumerSpec(),
          waitMs: 50,
        });
        if (!result.ok) throw result.error;
        await waitUntil(() => backend.pipelineInput !== null);
        const graph = backend.pipelineInput!;
        reportConsumerCut(graph);
        // The stop is requested but its completion is still in flight: the
        // interleaving the frozen record must never publish.
        if (requested) {
          graph.onConsumerFact!({
            kind: 'retirement-stop',
            operationId: graph.claim.operationId,
            decisionSequence: 1,
            stageIndex: 0,
            scope: 'stage-job',
            method: 'terminate-job',
            revision: 1,
            status: 'requested',
            error: null,
            atNativeMs: 1_021,
          });
        }
        graph.onStageExit({
          stageIndex: 0,
          exitCode: null,
          signal: 'SIGKILL',
          atNativeMs: 1_022,
          certainty: 'proved',
          terminated: false,
        });
        for (const stream of [
          graph.streams.exposed.stdout,
          ...graph.streams.exposed.stderr.map((item) => item.stream),
        ])
          graph.onProducerEnd(stream.streamNumber, {
            kind: 'eof',
            finalOffset: 0,
          });
        graph.onExit({
          exitCode: 0,
          signal: null,
          atNativeMs: 1_023,
          certainty: 'proved',
        });
        // A failed relay settlement latches the failure terminal at once, while
        // the retirement stop is still mutable.
        graph.onConsumerFact!({
          kind: 'relay-settlement',
          operationId: graph.claim.operationId,
          edgeIndex: 0,
          atNativeMs: 1_024,
          state: 'failed',
          readPrefix: 10,
          writtenPrefix: 8,
          retainedBytes: 0,
          discarded: [{ from: 8, to: 10 }],
          error: {
            code: 'NATIVE_ERROR',
            phase: 'write',
            certainty: 'proved',
            message: 'exact relay write failed',
            retryable: false,
            nativeCode: 5,
          },
        });
        await waitUntil(
          () => statusOf(broker, graph.claim.operationId).terminal !== null,
        );
        expect(statusOf(broker, graph.claim.operationId).terminal).toBe(
          'failed',
        );
        // The terminal is decided, but the durable record must not freeze a
        // snapshot whose reported stop can still move.
        expect(admission.transitionKinds).not.toContain('terminal');
        expect(admission.records.get(requestId)?.phase).not.toBe('terminal');
        if (controlLost) {
          const closed: OperationError = {
            code: 'NATIVE_HANDLE_STALE',
            phase: 'running',
            certainty: 'uncertain',
            message: 'worker connection closed',
            retryable: false,
          };
          // A generic fault can arrive while control still reports facts.
          graph.onFailure(closed);
          expect(admission.transitionKinds).not.toContain('terminal');
          expect(
            statusOf(broker, graph.claim.operationId).stages[0]?.retirement
              ?.stop?.status ?? null,
          ).toBe(requested ? 'requested' : null);
          graph.onConsumerControlLost!(closed);
        }
        if (!controlLost || recovered) {
          graph.onConsumerFact!({
            kind: 'retirement-stop',
            operationId: graph.claim.operationId,
            decisionSequence: 1,
            stageIndex: 0,
            scope: 'stage-job',
            method: 'terminate-job',
            revision: 2,
            status: 'completed',
            error: null,
            atNativeMs: 1_021,
          });
        }
        await waitUntil(
          () => admission.records.get(requestId)?.reservationsReleased === true,
        );
        const committed = (await admission.lookup(requestId))!;
        expect(committed).toMatchObject({
          phase: 'terminal',
          reservationsReleased: true,
        });
        expect(
          admission.transitionKinds.filter((kind) => kind === 'terminal'),
        ).toHaveLength(1);
        expect(
          admission.transitionKinds.filter((kind) => kind === 'resolve'),
        ).toHaveLength(1);
        expect(backend.releaseCalls).toBe(1);
        const expectedRetirement =
          controlLost && !recovered
            ? {
                status: 'unsettled',
                stop: {
                  status: 'failed',
                  revision: requested ? 2 : 1,
                  error: {
                    code: 'NATIVE_HANDLE_STALE',
                    phase: 'cleanup',
                    certainty: 'uncertain',
                    message: expect.stringContaining('control closed'),
                  },
                },
              }
            : {
                status: 'retired',
                stop: { status: 'completed', revision: recovered ? 3 : 2 },
              };
        const durable =
          committed.lookup.lookupKind === 'operation'
            ? committed.lookup.operation
            : undefined;
        const status = statusOf(broker, graph.claim.operationId);
        for (const view of [
          durable,
          broker.lookupLiveOperation(committed),
          status,
        ]) {
          expect(view).toMatchObject({
            terminal: 'failed',
            cleanupComplete: true,
          });
          expect(view?.stages[0]?.retirement).toMatchObject(expectedRetirement);
        }
      } finally {
        await broker.dispose();
        await output.close();
      }
    },
  );

  it.each(['write', 'cleanup'] as const)(
    'a failed relay settlement selects failure for %s without a duplicate error callback',
    async (phase) => {
      const { broker, backend, output } = await harness();
      backend.caps = {
        ...backend.caps,
        pipeline: true,
        pipelineConsumerRelay: 1,
      };
      const run = await broker.run({
        session: managedHandle,
        requestId,
        spec: consumerSpec(),
        waitMs: 50,
      });
      if (!run.ok) throw run.error;
      await waitUntil(() => backend.pipelineInput !== null);
      const graph = backend.pipelineInput!;
      graph.onConsumerFact!({
        kind: 'relay-settlement',
        operationId: graph.claim.operationId,
        edgeIndex: 0,
        atNativeMs: 1_024,
        state: 'failed',
        readPrefix: 10,
        writtenPrefix: 8,
        retainedBytes: 0,
        discarded: [{ from: 8, to: 10 }],
        error: {
          code: 'NATIVE_ERROR',
          phase,
          certainty: 'proved',
          message: 'exact relay write failed',
          retryable: false,
          nativeCode: 5,
        },
      });
      const status = statusOf(broker, graph.claim.operationId);
      expect(status.terminal).toBe('failed');
      expect(status.secondaryErrors).toContainEqual(
        expect.objectContaining({
          code: 'NATIVE_ERROR',
          nativeCode: 5,
          message: 'exact relay write failed',
        }),
      );
      await broker.dispose();
      await output.close();
    },
  );

  it('keeps the cancelled stage terminal while its selective stop is pending or lost', async () => {
    const { broker, backend, output } = await harness({
      limitOverrides: { cancellation: { cleanupObjectiveMs: 30 } },
    });
    backend.caps = {
      ...backend.caps,
      pipeline: true,
      pipelineConsumerRelay: 1,
    };
    try {
      const run = await broker.run({
        session: managedHandle,
        requestId,
        spec: consumerSpec(),
        waitMs: 50,
      });
      if (!run.ok) throw run.error;
      await waitUntil(() => backend.pipelineInput !== null);
      const graph = backend.pipelineInput!;
      const operation = graph.claim.operationId;
      reportConsumerCut(graph);
      graph.onConsumerFact!({
        kind: 'retirement-stop',
        operationId: operation,
        decisionSequence: 1,
        stageIndex: 0,
        scope: 'stage-job',
        method: 'terminate-job',
        revision: 1,
        status: 'requested',
        error: null,
        atNativeMs: 1_021,
      });
      expect(
        await broker.cancel({ session: managedHandle, operation }),
      ).toMatchObject({ ok: true });
      graph.onStageExit({
        stageIndex: 0,
        exitCode: null,
        signal: 'SIGKILL',
        atNativeMs: 1_023,
        certainty: 'proved',
        terminated: true,
      });
      expect(statusOf(broker, operation).stages[0]).toMatchObject({
        terminal: 'cancelled',
        retirement: { stop: { status: 'requested' } },
      });
      graph.onConsumerControlLost!({
        code: 'NATIVE_HANDLE_STALE',
        phase: 'running',
        certainty: 'uncertain',
        message: 'worker connection closed',
        retryable: false,
      });
      expect(statusOf(broker, operation).stages[0]).toMatchObject({
        terminal: 'cancelled',
        retirement: { status: 'unsettled', stop: { status: 'failed' } },
      });
    } finally {
      await broker.dispose();
      await output.close();
    }
  });

  it('keeps a consumer graph non-terminal past the cleanup objective until a cancel wins', async () => {
    const { broker, backend, output } = await harness({
      limitOverrides: {
        cancellation: { cleanupObjectiveMs: 30 },
      },
    });
    backend.caps = {
      ...backend.caps,
      pipeline: true,
      pipelineConsumerRelay: 1,
    };
    const run = await broker.run({
      session: managedHandle,
      requestId,
      spec: consumerSpec(),
      waitMs: 50,
    });
    if (!run.ok) throw run.error;
    await waitUntil(() => backend.pipelineInput !== null);
    const graph = backend.pipelineInput!;
    for (const ref of [
      graph.streams.exposed.stdout,
      ...graph.streams.exposed.stderr.map((item) => item.stream),
    ])
      graph.onProducerEnd(ref.streamNumber, { kind: 'eof', finalOffset: 0 });
    for (const stageIndex of [0, 1])
      graph.onStageExit({
        stageIndex,
        exitCode: 0,
        signal: null,
        atNativeMs: 1_020 + stageIndex,
        certainty: 'proved',
        terminated: false,
      });
    graph.onExit({
      exitCode: 0,
      signal: null,
      atNativeMs: 1_021,
      certainty: 'proved',
    });
    // The cleanup objective bounds a cancellation, it is not a loss trigger:
    // the graph stays non-terminal and queryable while relay proof is missing.
    await new Promise((resolve) => setTimeout(resolve, 120));
    expect(statusOf(broker, graph.claim.operationId).terminal).toBeNull();
    // A cancel wins.
    const cancelled = await broker.cancel({
      session: managedHandle,
      operation: graph.claim.operationId,
    });
    expect(cancelled.ok).toBe(true);
    await waitUntil(
      () => statusOf(broker, graph.claim.operationId).terminal !== null,
    );
    expect(statusOf(broker, graph.claim.operationId).terminal).toBe(
      'cancelled',
    );
    expect(
      statusOf(broker, graph.claim.operationId).terminalCause,
    ).toMatchObject({
      kind: 'cancelled',
    });
    expect((await broker.dispose()).pending).toEqual([]);
    await output.close();
  });
  it('keeps consumer unavailable on a strict backend and refuses excessive thread demand before ownership', async () => {
    const { broker, backend, registry, output } = await harness();
    backend.caps = { ...backend.caps, pipeline: true };
    expect(
      await broker.run({
        session: managedHandle,
        requestId,
        spec: consumerSpec(),
      }),
    ).toMatchObject({
      ok: false,
      error: { code: 'CAPABILITY_UNAVAILABLE' },
    });
    backend.caps = { ...backend.caps, pipelineConsumerRelay: 1 };
    expect(
      await broker.run({
        session: managedHandle,
        requestId,
        spec: consumerSpec(8),
      }),
    ).toMatchObject({
      ok: false,
      error: {
        code: 'CAPACITY_EXCEEDED',
        dimension: 'threads.blockingPoolPerWorker',
      },
    });
    expect(registry.captures).toBe(0);
    expect(backend.allocations).toBe(0);
    expect((await broker.dispose()).pending).toEqual([]);
    await output.close();
  });

  it('charges relay memory through the capture reservation and requires raw-exit, stop and relay proof before success', async () => {
    let buffers: readonly number[] | undefined;
    const { broker, backend, output } = await harness({
      wrapStore: (store) => {
        const prepare = store.prepare.bind(store);
        store.prepare = (captures, options) => {
          buffers = options?.internalBuffers?.perBufferBytes;
          return prepare(captures, options);
        };
        return store;
      },
    });
    backend.caps = {
      ...backend.caps,
      pipeline: true,
      pipelineConsumerRelay: 1,
    };
    const run = await broker.run({
      session: managedHandle,
      requestId,
      spec: consumerSpec(),
      waitMs: 50,
    });
    if (!run.ok) throw run.error;
    await waitUntil(() => backend.pipelineInput !== null);
    const graph = backend.pipelineInput!;
    expect(graph.config.completion).toBe('consumer');
    expect(buffers).toEqual([
      Math.min(limits.bytes.dataChunk, limits.bytes.queuedPerStream),
    ]);
    const action = reportConsumerCut(graph);
    const status = () => statusOf(broker, graph.claim.operationId);
    expect(status().retirements).toMatchObject([
      { sequence: 1, targets: [{ stageIndex: 0, root: 'live' }] },
    ]);
    graph.onStageExit({
      stageIndex: 0,
      exitCode: 7,
      signal: null,
      atNativeMs: 1_021,
      certainty: 'proved',
      terminated: true,
    });
    for (const ref of [
      graph.streams.exposed.stdout,
      ...graph.streams.exposed.stderr.map((item) => item.stream),
    ])
      graph.onProducerEnd(ref.streamNumber, { kind: 'eof', finalOffset: 0 });
    graph.onExit({
      exitCode: 0,
      signal: null,
      atNativeMs: 1_015,
      certainty: 'proved',
    });
    expect(status().terminal).toBeNull();
    expect(status().stages[0]).toMatchObject({
      exitCode: 7,
      retirement: { status: 'pending' },
    });
    graph.onConsumerFact!({
      kind: 'retirement-stop',
      operationId: graph.claim.operationId,
      decisionSequence: 1,
      stageIndex: 0,
      scope: 'stage-job',
      method: 'terminate-job',
      revision: 1,
      status: 'completed',
      error: null,
      atNativeMs: 1_022,
    });
    expect(status().terminal).toBeNull();
    graph.onConsumerFact!({
      kind: 'relay-settlement',
      operationId: graph.claim.operationId,
      edgeIndex: 0,
      atNativeMs: 1_024,
      state: 'settled',
      readPrefix: 10,
      writtenPrefix: 8,
      retainedBytes: 0,
      discarded: [{ from: 8, to: 10 }],
      error: null,
    });
    await waitUntil(() => status().terminal === 'succeeded');
    expect(status().stages[0]).toMatchObject({
      terminal: 'retired',
      exitCode: 7,
      retirement: { status: 'retired', stop: { status: 'completed' } },
    });
    const version = status().version;
    graph.onConsumerFact!(action);
    expect(status().version).toBe(version);
    const view = status();
    view.retirements![0]!.targets[0]!.stageIndex = 99;
    expect(status().retirements![0]!.targets[0]!.stageIndex).toBe(0);
    await waitUntil(() => status().cleanupComplete);
    expect((await broker.dispose()).pending).toEqual([]);
    await output.close();
  });

  it('does not upgrade an uncertain managed exit or an already selected cancellation', async () => {
    for (const mode of ['uncertain', 'cancelled'] as const) {
      const { broker, backend, output } = await harness();
      backend.caps = {
        ...backend.caps,
        pipeline: true,
        pipelineConsumerRelay: 1,
      };
      const run = await broker.run({
        session: managedHandle,
        requestId,
        spec: consumerSpec(),
        waitMs: 50,
      });
      if (!run.ok) throw run.error;
      await waitUntil(() => backend.pipelineInput !== null);
      const graph = backend.pipelineInput!;
      reportConsumerCut(graph);
      if (mode === 'cancelled')
        await broker.cancel({
          session: managedHandle,
          operation: graph.claim.operationId,
        });
      graph.onStageExit({
        stageIndex: 0,
        exitCode: 7,
        signal: null,
        atNativeMs: 1_021,
        certainty: mode === 'uncertain' ? 'uncertain' : 'proved',
        terminated: true,
      });
      expect(statusOf(broker, graph.claim.operationId).terminal).toBe(
        mode === 'uncertain' ? 'lost' : 'cancelled',
      );
      await broker.dispose();
      await output.close();
    }
  });
});

describe('operation status owning-session expiry', () => {
  it('projects the current owning-session expiry without caching or renewal', async () => {
    const h = await harness();
    try {
      const run = await h.broker.run({
        session: managedHandle,
        requestId,
        spec: spawnSpec(),
        waitMs: 0,
      });
      if (!run.ok) throw run.error;
      const operation = run.value.operation.operationId;
      const before = h.registry.describeOwnerCalls;
      h.registry.ownerExpiry = '2026-01-02T03:04:05.000Z';
      expect(statusOf(h.broker, operation).expiresAt).toBe(
        '2026-01-02T03:04:05.000Z',
      );
      h.registry.ownerExpiry = '2026-01-02T03:09:05.000Z';
      const later = statusOf(h.broker, operation);
      expect(later.expiresAt).toBe('2026-01-02T03:09:05.000Z');
      expect(statusOf(h.broker, operation).expiresAt).toBe(later.expiresAt);
      expect(h.registry.describeOwnerCalls).toBe(before + 3);
      expect(h.registry.ownerExpiry).toBe('2026-01-02T03:09:05.000Z');
    } finally {
      await h.broker.dispose();
      await h.output.close();
    }
  });

  it('reports no expiry for a closed session and refuses a reset generation', async () => {
    const h = await harness();
    try {
      const run = await h.broker.run({
        session: managedHandle,
        requestId,
        spec: spawnSpec(),
        waitMs: 0,
      });
      if (!run.ok) throw run.error;
      const operation = run.value.operation.operationId;
      h.registry.ownerExpiry = '2026-01-02T03:04:05.000Z';
      expect(statusOf(h.broker, operation).expiresAt).toBe(
        '2026-01-02T03:04:05.000Z',
      );
      h.registry.state = 'closed';
      expect(statusOf(h.broker, operation).expiresAt).toBeNull();
      h.registry.state = 'open';
      // A reset advances the generation. A stale handle fails the handle
      // fence, and the current handle reaches an operation of the previous
      // generation, which is SESSION_GENERATION_STALE for ordinary
      // observation (ACCEPTANCE API-01). The wrapped successor expiry is never
      // borrowed because the observation is refused, not re-projected.
      h.registry.generation += 1;
      const currentHandle = descriptorHandle({
        hostId: owner.hostId,
        brokerInstance: owner.brokerInstance,
        sessionId: owner.sessionId,
        generation: owner.generation + 1,
      });
      const stale = h.broker.status({
        session: managedHandle,
        operation,
      });
      expect(stale.ok ? 'accepted' : stale.error.code).toBe(
        'SESSION_GENERATION_STALE',
      );
      const current = h.broker.status({
        session: currentHandle,
        operation,
      });
      expect(current.ok ? 'accepted' : current.error.code).toBe(
        'SESSION_GENERATION_STALE',
      );
    } finally {
      await h.broker.dispose();
      await h.output.close();
    }
  });

  it('re-projects a retained terminal record from the current owner without replay', async () => {
    const h = await harness();
    try {
      h.registry.ownerExpiry = '2026-01-02T03:04:05.000Z';
      const first = await h.broker.run({
        session: managedHandle,
        requestId,
        spec: spawnSpec(),
        waitMs: 30,
      });
      if (!first.ok) throw first.error;
      await completeSuccess(h.backend, 'x');
      const operation = first.value.operation.operationId;
      await waitUntil(() => statusOf(h.broker, operation).terminal !== null);
      const stored = await h.admission.lookup(requestId);
      if (stored === null || stored.lookup.lookupKind !== 'operation')
        throw new Error('durable terminal record missing');
      expect(stored.phase).toBe('terminal');
      expect(stored.lookup.operation.expiresAt).toBe(
        '2026-01-02T03:04:05.000Z',
      );
      const recorded = JSON.stringify(stored);
      const allocations = h.backend.allocations;

      h.registry.ownerExpiry = '2026-01-02T03:07:05.000Z';
      const refreshed = await h.broker.run({
        session: managedHandle,
        requestId,
        spec: spawnSpec(),
        waitMs: 30,
      });
      if (!refreshed.ok) throw refreshed.error;
      expect(refreshed.value.status.expiresAt).toBe('2026-01-02T03:07:05.000Z');

      h.registry.state = 'closed';
      const closed = await h.broker.run({
        session: managedHandle,
        requestId,
        spec: spawnSpec(),
        waitMs: 30,
      });
      if (!closed.ok) throw closed.error;
      expect(closed.value.status.expiresAt).toBeNull();

      h.registry.state = 'expired';
      h.registry.ownerExpiry = '2026-01-02T03:04:05.000Z';
      const expired = await h.broker.run({
        session: managedHandle,
        requestId,
        spec: spawnSpec(),
        waitMs: 30,
      });
      if (!expired.ok) throw expired.error;
      expect(expired.value.status.expiresAt).toBe('2026-01-02T03:04:05.000Z');

      expect(h.backend.allocations).toBe(allocations);
      expect(JSON.stringify(await h.admission.lookup(requestId))).toBe(
        recorded,
      );
    } finally {
      await h.broker.dispose();
      await h.output.close();
    }
  });
});

describe('duplicate io_run admission windows', () => {
  const request = {
    session: managedHandle,
    requestId,
    spec: spawnSpec(),
    waitMs: 0,
  };

  it('waits for initial durability and replays the exact live provisional owner', async () => {
    const { broker, admission, backend, output } = await harness();
    let publishing = false;
    let publish!: () => void;
    let allocate!: () => void;
    const publication = new Promise<void>((resolve) => {
      publish = resolve;
    });
    const allocation = new Promise<void>((resolve) => {
      allocate = resolve;
    });
    Object.assign(admission, {
      async ensureProvisional(candidate: AdmissionCandidate) {
        publishing = true;
        await publication;
        const stored = {
          ...record({
            requestId: candidate.requestId,
            version: 1,
            phase: 'admitted',
            lookup: candidate.lookup,
            workerIncarnation: null,
          }),
          canonicalHash: candidate.canonicalHash,
          provisional: true,
        };
        admission.records.set(candidate.requestId, stored);
        return { ok: true as const, record: stored };
      },
    });
    const allocateStreams = backend.allocateStreams.bind(backend);
    backend.allocateStreams = async (...args) => {
      await allocation;
      return allocateStreams(...args);
    };

    const first = broker.run(request);
    try {
      await waitUntil(() => publishing);
      expect(await admission.lookup(requestId)).toBeNull();
      const duplicate = broker.run(request);
      const lookup = admission.lookup.bind(admission);
      admission.lookup = async () => {
        admission.lookup = lookup;
        throw {
          code: 'INTERNAL',
          phase: 'admission',
          message: 'admission commit is still pending',
          retryable: true,
        };
      };
      const duringWrite = broker.run(request);
      const stillWaiting = Symbol('still waiting');
      expect(
        await Promise.race([
          duplicate,
          duringWrite,
          new Promise((resolve) => setImmediate(() => resolve(stillWaiting))),
        ]),
      ).toBe(stillWaiting);
      publish();
      const [opened, joined, joinedDuringWrite] = await Promise.all([
        first,
        duplicate,
        duringWrite,
      ]);
      if (!opened.ok) throw opened.error;
      const operation = opened.value.operation.operationId;
      for (const result of [joined, joinedDuringWrite]) {
        if (!result.ok) throw result.error;
        expect(result.value.operation.operationId).toBe(operation);
      }
      const provisional = await admission.lookup(requestId);
      expect(provisional).toMatchObject({
        phase: 'admitted',
        provisional: true,
      });
      expect(backend.spawnInput).toBeNull();

      const current = statusOf(broker, operation);
      expect(broker.lookupLiveOperation(provisional)).toEqual(current);
      const replay = await broker.run(request);
      if (!replay.ok) throw replay.error;
      expect(replay.value.status.operationId).toBe(operation);
      expect(replay.value.status.version).toBeGreaterThanOrEqual(
        current.version,
      );

      allocate();
      await completeSuccess(backend, 'x');
      expect(backend.allocations).toBe(1);
    } finally {
      publish();
      allocate();
      await first;
      await broker.dispose();
      await output.close();
    }
  });

  it('bounds a duplicate wait without launching or cancelling the original admission', async () => {
    const { broker, admission, registry, backend, output } = await harness();
    registry.brokerLimits = {
      ...limits,
      operations: { ...limits.operations, runWaitMaxMs: 25 },
    };
    let publishing = false;
    let publish!: () => void;
    const gate = new Promise<void>((resolve) => {
      publish = resolve;
    });
    const error: OperationError = {
      code: 'CAPACITY_EXCEEDED',
      phase: 'admission',
      message: 'fixture publication refusal',
      retryable: false,
      certainty: 'proved',
    };
    let writes = 0;
    Object.assign(admission, {
      async ensureProvisional() {
        writes += 1;
        publishing = true;
        await gate;
        return { ok: false as const, error };
      },
    });
    const first = broker.run(request);
    try {
      await waitUntil(() => publishing);
      expect(await broker.run(request)).toMatchObject({
        ok: false,
        error: {
          code: 'DEADLINE_EXPIRED',
          phase: 'admission',
          retryable: false,
        },
      });
      expect(writes).toBe(1);
      expect(backend.allocations).toBe(0);

      const joined = broker.run(request);
      await new Promise<void>((resolve) => setImmediate(resolve));
      publish();
      const refusal = { ok: false, error };
      expect(await Promise.all([first, joined])).toEqual([refusal, refusal]);
      expect(broker.diagnostics().retained).toBe(0);
    } finally {
      publish();
      await first;
      await broker.dispose();
      await output.close();
    }
  });

  it('replays the definite prelaunch refusal while its journal write is held', async () => {
    const { broker, admission, registry, backend, output } = await harness();
    let allowPreparation!: () => void;
    let allowPublication!: () => void;
    let observeRefusal!: (error: OperationError) => void;
    const preparation = new Promise<void>((resolve) => {
      allowPreparation = resolve;
    });
    const publication = new Promise<void>((resolve) => {
      allowPublication = resolve;
    });
    const refusal = new Promise<OperationError>((resolve) => {
      observeRefusal = resolve;
    });
    let writes = 0;
    registry.acquireManagedOperation = async () => {
      await preparation;
      return {
        ok: false,
        error: {
          code: 'CAPACITY_EXCEEDED',
          phase: 'admission',
          message: 'fixture graph capacity exhausted',
          retryable: false,
          certainty: 'proved',
        },
      };
    };
    Object.assign(admission, {
      async ensureProvisional(candidate: AdmissionCandidate) {
        const stored = {
          ...record({
            requestId: candidate.requestId,
            version: 1,
            phase: 'admitted',
            lookup: candidate.lookup,
            workerIncarnation: null,
          }),
          canonicalHash: candidate.canonicalHash,
          provisional: true,
        };
        admission.records.set(candidate.requestId, stored);
        return { ok: true as const, record: stored };
      },
      async refuseProvisional(id: string, error: OperationError) {
        writes += 1;
        observeRefusal(error);
        await publication;
        const pending = (await admission.lookup(id))!;
        const live = broker.lookupLiveOperation(pending)!;
        admission.records.set(id, {
          ...pending,
          provisional: false,
          phase: 'terminal',
          refusal: error,
          lookup: { lookupKind: 'operation', operation: live },
        });
      },
    });

    try {
      const first = await broker.run(request);
      if (!first.ok) throw first.error;
      expect(first.value.status.terminal).toBeNull();
      allowPreparation();

      const error = await refusal;
      const pending = await admission.lookup(requestId);
      expect(pending).toMatchObject({ phase: 'admitted', provisional: true });
      expect(broker.lookupLiveOperation(pending)).toMatchObject({
        operationId: first.value.operation.operationId,
        terminal: 'failed',
        cleanupComplete: true,
        terminalCause: {
          kind: 'launch-failure',
          error: { code: 'CAPACITY_EXCEEDED' },
        },
      });
      expect(await broker.run(request)).toEqual({ ok: false, error });

      allowPublication();
      await waitUntil(() => broker.diagnostics().finalized === 1);
      expect(await broker.run(request)).toEqual({ ok: false, error });
      expect(writes).toBe(1);
      expect(backend.allocations).toBe(0);
    } finally {
      allowPreparation();
      allowPublication();
      await broker.dispose();
      await output.close();
    }
  });

  it('keeps the winning entry until its held terminal commit and durable resolution', async () => {
    const { broker, admission, backend, output } = await harness();
    const transition = admission.transition.bind(admission);
    let committing = false;
    let commit!: () => void;
    const terminalCommit = new Promise<void>((resolve) => {
      commit = resolve;
    });
    admission.transition = async (expected, event) => {
      if (event.kind === 'terminal') {
        committing = true;
        await terminalCommit;
      }
      return transition(expected, event);
    };
    try {
      const first = await broker.run(request);
      if (!first.ok) throw first.error;
      const operation = first.value.operation.operationId;
      await completeSuccess(backend, 'x');
      await waitUntil(() => committing);
      const started = await admission.lookup(requestId);
      expect(started).toMatchObject({ phase: 'started' });
      expect(broker.expireRetained()).toBe(0);
      const live = statusOf(broker, operation);
      expect(live.terminal).toBe('succeeded');
      expect(broker.lookupLiveOperation(started)).toEqual(live);
      const during = await broker.run(request);
      expect(during).toMatchObject({
        ok: true,
        value: { status: { operationId: operation, terminal: 'succeeded' } },
      });

      commit();
      await waitUntil(() => broker.diagnostics().finalized === 1);
      const settled = await admission.lookup(requestId);
      if (settled?.lifecycleResolvedAt == null)
        throw new Error('Expected a durably resolved result.');
      expect(settled.phase).toBe('terminal');
      admission.now =
        settled.lifecycleResolvedAt + limits.records.completedRetentionMs;
      expect(broker.expireRetained()).toBe(1);
      expect(broker.lookupLiveOperation(settled)).toBeNull();
      expect(
        broker.status({ session: managedHandle, operation }),
      ).toMatchObject({
        ok: false,
        error: { code: 'OPERATION_UNKNOWN' },
      });
      expect(await broker.run(request)).toMatchObject({
        ok: true,
        value: { status: { operationId: operation, terminal: 'succeeded' } },
      });
      expect(backend.allocations).toBe(1);
    } finally {
      commit();
      await broker.dispose();
      await output.close();
    }
  });

  it('refuses a started record from a previous broker even with the same caller arguments', async () => {
    const { broker, admission, backend, output } = await harness();
    try {
      const first = await broker.run(request);
      if (!first.ok) throw first.error;
      await waitUntil(() => backend.spawnInput !== null);
      const started = await admission.lookup(requestId);
      if (started?.lookup.lookupKind !== 'operation')
        throw new Error('Expected the started request.');
      const foreign = {
        ...started,
        owner: { ...owner, brokerInstance: 'previous-broker' },
      };
      admission.records.set(requestId, foreign);
      try {
        expect(broker.lookupLiveOperation(foreign)).toBeNull();
        expect(await broker.run(request)).toMatchObject({
          ok: false,
          error: { code: 'REQUEST_CONFLICT', retryable: false },
        });
      } finally {
        admission.records.set(requestId, started);
      }
      await completeSuccess(backend, 'x');
      expect(backend.allocations).toBe(1);
    } finally {
      await broker.dispose();
      await output.close();
    }
  });
});

describe('operation broker', () => {
  it('finishes the launch state of an unlaunched stage without inventing an exit', async () => {
    const { broker, backend } = await harness();
    backend.caps = { ...backend.caps, pipeline: true };
    const failure = {
      code: 'NATIVE_ERROR' as const,
      phase: 'launch' as const,
      message: 'stage launch failed',
      retryable: false,
    };
    backend.spawnPipeline = async (input) => {
      backend.pipelineInput = input;
      input.onStageLaunch?.({ stageIndex: 0, state: 'launched', error: null });
      input.onStageLaunch?.({ stageIndex: 1, state: 'failed', error: failure });
      input.onStageLaunch?.({
        stageIndex: 2,
        state: 'not-launched',
        error: null,
      });
      input.onStageExit({
        stageIndex: 0,
        exitCode: 0,
        signal: null,
        atNativeMs: 2000,
        certainty: 'proved',
        terminated: true,
      });
      throw failure;
    };
    try {
      await broker.run({
        session: managedHandle,
        requestId,
        waitMs: 1000,
        spec: {
          kind: 'pipeline',
          stages: [0, 1, 2].map(() => ({ program: process.execPath })),
          stdin: 'closed',
          completion: 'strict',
        },
      });
      await waitUntil(() => backend.pipelineInput !== null);
      const operation = backend.pipelineInput!.claim.operationId;
      await waitUntil(() => statusOf(broker, operation).terminal === 'failed');
      expect(statusOf(broker, operation).stages[2]).toMatchObject({
        launch: 'not-launched',
        state: 'draining',
        terminal: null,
        exitCode: null,
        signal: null,
      });
    } finally {
      await broker.dispose();
    }
  });

  it('refuses changed pipeline retries before acquiring another owner', async () => {
    const { broker, backend, registry } = await harness();
    backend.caps = { ...backend.caps, pipeline: true };
    const spec: Extract<IoSpec, { kind: 'pipeline' }> = {
      kind: 'pipeline',
      stages: [
        { program: process.execPath, args: ['first'] },
        { program: process.execPath, args: ['last'] },
      ],
      stdin: 'closed',
      completion: 'strict',
    };
    try {
      const first = await broker.run({
        session: managedHandle,
        requestId,
        spec,
        waitMs: 1000,
      });
      if (!first.ok) throw first.error;
      await waitUntil(() => backend.pipelineInput !== null);
      for (const changed of [
        {
          ...spec,
          stages: [{ ...spec.stages[0]!, args: ['changed'] }, spec.stages[1]!],
        },
        { ...spec, stages: [spec.stages[0]!] },
        { ...spec, stages: [...spec.stages].reverse() },
        { ...spec, completion: 'consumer' as const },
      ]) {
        expect(
          await broker.run({
            session: managedHandle,
            requestId,
            spec: changed,
          }),
        ).toMatchObject({
          ok: false,
          error: { code: 'REQUEST_CONFLICT' },
        });
      }
      expect(
        await broker.run({
          session: managedHandle,
          requestId,
          spec: structuredClone(spec),
        }),
      ).toMatchObject({
        ok: true,
        value: {
          operation: { operationId: first.value.operation.operationId },
        },
      });
      expect(registry.captures).toBe(1);
      expect(backend.allocations).toBe(1);
    } finally {
      await broker.dispose();
    }
  });

  it('binds shell scripts and command-file targets to their request identity', () => {
    const shell: Extract<IoSpec, { kind: 'shell' }> = {
      kind: 'shell',
      engine: 'pwsh',
      mode: 'script',
      script: 'Write-Output first',
    };
    for (const patch of [
      { script: 'Write-Output second' },
      { engine: 'windows-powershell' as const },
      { profile: true },
      { interactive: true },
      { decoder: 'utf-16le' as const },
    ]) {
      expect(
        callerHash(managedHandle, requestId, { ...shell, ...patch }),
      ).not.toBe(callerHash(managedHandle, requestId, shell));
    }
    const command: Extract<IoSpec, { kind: 'cmd-file' }> = {
      kind: 'cmd-file',
      path: 'first.cmd',
      args: ['same'],
    };
    expect(
      callerHash(managedHandle, requestId, { ...command, path: 'second.cmd' }),
    ).not.toBe(callerHash(managedHandle, requestId, command));
  });

  it('explains every pipeline stage without ownership or output effects', async () => {
    const { broker, backend, registry, admission } = await harness();
    backend.caps = { ...backend.caps, pipeline: true };
    const result = await broker.explain({
      session: managedHandle,
      spec: {
        kind: 'pipeline',
        deadlineMs: 5000,
        stages: [
          { program: process.execPath, args: ['a'] },
          { program: process.execPath, args: ['b'] },
        ],
        stdin: 'closed',
        completion: 'strict',
      },
    });
    expect(result).toMatchObject({
      ok: true,
      value: {
        kind: 'pipeline',
        program: null,
        argv: [],
        budgets: { deadlineAt: null, deadlineMs: 5000 },
        stages: [
          {
            index: 0,
            program: process.execPath,
            argv: ['a'],
            stdin: 'graph',
            stdout: 'edge',
          },
          {
            index: 1,
            program: process.execPath,
            argv: ['b'],
            stdin: 'edge',
            stdout: 'capture',
          },
        ],
      },
    });
    expect(registry.captures).toBe(0);
    expect(backend.allocations).toBe(0);
    expect(admission.records.size).toBe(0);
    await broker.dispose();
  });
  it('owns a pipeline once and keeps every exposed stderr identity separate', async () => {
    const { broker, backend, registry, output } = await harness();
    backend.caps = { ...backend.caps, pipeline: true };
    const result = await broker.run({
      session: managedHandle,
      requestId,
      waitMs: 1000,
      spec: {
        kind: 'pipeline',
        stages: [
          { program: process.execPath, args: ['first'] },
          { program: process.execPath, args: ['last'] },
        ],
        stdin: 'pipe',
        completion: 'strict',
        output: { capture: 'artifact' },
      },
    });
    expect(result.ok).toBe(true);
    if (!result.ok) throw result.error;
    await waitUntil(() => backend.pipelineInput !== null);
    const graph = backend.pipelineInput!;
    expect(backend.spawnInput).toBeNull();
    expect(registry.captures).toBe(1);
    expect(registry.lastResources).toMatchObject({
      processes: 2,
      streams: 6,
      ptys: 0,
    });
    const readers = [
      graph.streams.exposed.stdout,
      ...graph.streams.exposed.stderr.map((item) => item.stream),
    ];
    const texts = ['result', 'err-zero', 'err-one'];
    for (const [index, reader] of readers.entries()) {
      expect(
        await graph.onOutput(reader.streamNumber, {
          offset: 0,
          bytes: Buffer.from(texts[index]!),
          observation: null,
        }),
      ).toMatchObject({ acceptedBytes: texts[index]!.length, error: null });
      graph.onProducerEnd(reader.streamNumber, {
        kind: 'eof',
        finalOffset: texts[index]!.length,
      });
    }
    graph.onStageExit({
      stageIndex: 0,
      exitCode: 0,
      signal: null,
      atNativeMs: 2000,
      certainty: 'proved',
      terminated: false,
    });
    expect(
      statusOf(broker, result.value.operation.operationId).terminal,
    ).toBeNull();
    graph.onStageExit({
      stageIndex: 1,
      exitCode: 0,
      signal: null,
      atNativeMs: 2001,
      certainty: 'proved',
      terminated: false,
    });
    graph.onExit({
      exitCode: 0,
      signal: null,
      atNativeMs: 2001,
      certainty: 'proved',
    });
    await waitUntil(
      () =>
        statusOf(broker, result.value.operation.operationId).terminal ===
        'succeeded',
    );
    const status = statusOf(broker, result.value.operation.operationId);
    expect(status.stages.map((stage) => stage.counters)).toEqual([
      { stdin: 0, stdout: null, stderr: 8 },
      { stdin: null, stdout: 6, stderr: 7 },
    ]);
    expect(
      status.streams
        .filter((item) => item.stream.direction === 'out')
        .map((item) => item.stageIndex),
    ).toEqual([1, 0, 1]);
    const waited = await broker.wait({
      session: managedHandle,
      operation: status.operationId,
      maxWaitMs: 1,
    });
    expect(waited.ok && waited.value.cursor.streams).toEqual(
      Object.fromEntries(
        readers.map((reader, index) => [
          String(reader.streamNumber),
          texts[index]!.length,
        ]),
      ),
    );
    const preview = await output.preview({
      cursors: readers.map((reader, index) => ({
        stream: reader,
        cursor: 0,
        stageIndex: index === 0 ? 1 : index - 1,
      })),
      maxBytes: 4096,
      maxEstimatedTokens: 1024,
      maxEncodedBytes: 65536,
    });
    expect(
      preview.ok &&
        preview.value.streams.map((item) => [
          item.streamNumber,
          item.stageIndex,
          item.text,
        ]),
    ).toEqual(
      readers.map((reader, index) => [
        reader.streamNumber,
        index === 0 ? 1 : index - 1,
        texts[index],
      ]),
    );
    const tiny = await output.preview({
      cursors: readers.map((stream) => ({ stream, cursor: 0 })),
      maxBytes: 4096,
      maxEstimatedTokens: 1024,
      maxEncodedBytes: 256,
    });
    expect(tiny).toMatchObject({
      ok: false,
      error: { code: 'RESPONSE_TOO_LARGE' },
    });
    const internal = await broker.read({
      session: managedHandle,
      selector: {
        operation: status.operationId,
        streamNumber: graph.streams.stages[0]!.stdout,
        direction: 'out',
      },
      cursor: 0,
      maxBytes: 100,
      decoder: 'bytes',
    });
    expect(internal).toMatchObject({
      ok: false,
      error: { code: 'STREAM_UNBOUND' },
    });
    expect(await broker.dispose()).toMatchObject({ pending: [] });
  });

  it('does not turn a successful final stage into graph success after an upstream failure', async () => {
    const { broker, backend } = await harness();
    backend.caps = { ...backend.caps, pipeline: true };
    const result = await broker.run({
      session: managedHandle,
      requestId,
      waitMs: 1000,
      spec: {
        kind: 'pipeline',
        stages: [{ program: process.execPath }, { program: process.execPath }],
        stdin: 'closed',
        completion: 'strict',
      },
    });
    if (!result.ok) throw result.error;
    await waitUntil(() => backend.pipelineInput !== null);
    const graph = backend.pipelineInput!;
    for (const reader of [
      graph.streams.exposed.stdout,
      ...graph.streams.exposed.stderr.map((item) => item.stream),
    ])
      graph.onProducerEnd(reader.streamNumber, { kind: 'eof', finalOffset: 0 });
    graph.onStageExit({
      stageIndex: 0,
      exitCode: 7,
      signal: null,
      atNativeMs: 2000,
      certainty: 'proved',
      terminated: false,
    });
    graph.onStageExit({
      stageIndex: 1,
      exitCode: 0,
      signal: null,
      atNativeMs: 2001,
      certainty: 'proved',
      terminated: false,
    });
    graph.onExit({
      exitCode: 0,
      signal: null,
      atNativeMs: 2001,
      certainty: 'proved',
    });
    const status = statusOf(broker, result.value.operation.operationId);
    expect(status.terminal).toBe('failed');
    expect(status.stages.map((stage) => stage.exitCode)).toEqual([7, 0]);
    await broker.dispose();
  });

  it('refuses unavailable graph semantics before acquiring ownership', async () => {
    const { broker, backend, registry } = await harness();
    backend.caps = { ...backend.caps, pipeline: true };
    for (const spec of [
      {
        kind: 'pipeline' as const,
        stages: [{ program: process.execPath }],
        stdin: 'closed' as const,
        completion: 'consumer' as const,
      },
      {
        kind: 'pipeline' as const,
        stages: [{ program: process.execPath, deadlineMs: 1000 }],
        stdin: 'closed' as const,
        completion: 'strict' as const,
        deadlineMs: 5000,
      },
    ])
      expect(
        await broker.run({ session: managedHandle, requestId, spec }),
      ).toMatchObject({ ok: false, error: { code: 'CAPABILITY_UNAVAILABLE' } });
    expect(registry.captures).toBe(0);
    expect(backend.allocations).toBe(0);
    await broker.dispose();
  });

  it('snapshots request semantics before a held retained lookup', async () => {
    const { broker, backend, admission } = await harness();
    let unblock!: () => void;
    admission.lookupGate = new Promise<void>((resolve) => {
      unblock = resolve;
    });
    const spec: Extract<IoSpec, { kind: 'spawn' }> = {
      kind: 'spawn',
      program: process.execPath,
      args: ['original'],
      mode: 'bytes',
      env: { SNAPSHOT_VALUE: 'original' },
    };
    const expected = structuredClone(spec);
    const running = broker.run({
      session: managedHandle,
      requestId,
      spec,
      waitMs: 1000,
    });
    spec.args![0] = 'changed';
    spec.env!['SNAPSHOT_VALUE'] = 'changed';
    unblock();
    const result = await running;
    expect(result.ok).toBe(true);
    await waitUntil(() => backend.spawnInput !== null);
    expect(backend.spawnInput!.config.argv).toEqual(['original']);
    expect(backend.spawnInput!.config.env['SNAPSHOT_VALUE']).toBe('original');
    expect(admission.records.get(requestId)?.canonicalHash).toBe(
      callerHash(managedHandle, requestId, expected),
    );
    await broker.dispose();
  });
  it('preserves a rejected write prefix and never repeats its side effects', async () => {
    const { broker, backend, output } = await harness();
    const run = await broker.run({
      session: managedHandle,
      requestId,
      spec: spawnSpec({ stdin: 'pipe' }),
      waitMs: 50,
    });
    if (!run.ok) throw run.error;
    await waitUntil(() =>
      statusOf(broker, run.value.operation.operationId).streams.some(
        (stream) => stream.stream.direction === 'in',
      ),
    );
    const selector = {
      operation: run.value.operation.operationId,
      streamNumber: 3,
      direction: 'in' as const,
    };
    const error = {
      code: 'NATIVE_ERROR' as const,
      phase: 'write' as const,
      retryable: false,
      message: 'partial write refused',
    };
    backend.writeOutcomes.push({
      kind: 'rejected',
      acceptedBytes: 2,
      writtenBytes: 1,
      certainty: 'proved',
      error,
    });
    const input = {
      session: managedHandle,
      selector,
      writeId: 'partial',
      offset: 0,
      bytes: Buffer.from('abcd'),
    };
    const failed = await broker.write(input);
    expect(failed).toMatchObject({
      ok: false,
      error: { message: error.message },
    });
    const replay = await broker.write(input);
    expect(replay).toEqual(failed);
    expect(backend.writes).toHaveLength(1);
    expect(
      statusOf(broker, run.value.operation.operationId).streams.find(
        (stream) => stream.stream.direction === 'in',
      )?.counters,
    ).toMatchObject({ accepted: 2, written: 1 });
    expect(
      await broker.write({
        ...input,
        writeId: 'continuation',
        offset: 2,
        bytes: Buffer.from('cd'),
      }),
    ).toMatchObject({ ok: true, value: { nextOffset: 4 } });
    await broker.dispose();
    await output.close();
  });

  it('returns a structured close error and permits the identical close retry', async () => {
    const { broker, backend, output } = await harness();
    const run = await broker.run({
      session: managedHandle,
      requestId,
      spec: spawnSpec({ stdin: 'pipe' }),
      waitMs: 50,
    });
    if (!run.ok) throw run.error;
    // A launch that has not prepared its streams yet has no stdin to fence, so
    // the close waits for the binding it addresses instead of the run window.
    await waitUntil(() =>
      statusOf(broker, run.value.operation.operationId).streams.some(
        (stream) => stream.stream.direction === 'in',
      ),
    );
    let calls = 0;
    backend.closeStdin = async () => {
      calls++;
      if (calls === 1) throw new Error('lost close acknowledgement');
      return { kind: 'accepted', fence: 'applied', finalOffset: 0 };
    };
    const input = {
      session: managedHandle,
      selector: {
        operation: run.value.operation.operationId,
        streamNumber: 3,
        direction: 'in' as const,
      },
      finalOffset: 0,
    };
    expect(await broker.closeStdin(input)).toMatchObject({
      ok: false,
      error: { phase: 'write' },
    });
    expect(await broker.closeStdin(input)).toMatchObject({
      ok: true,
      value: { fence: 'applied' },
    });
    expect(await broker.closeStdin(input)).toMatchObject({
      ok: true,
      value: { fence: 'applied' },
    });
    expect(calls).toBe(2);
    await broker.dispose();
    await output.close();
  });

  it('retains a native allocation identity through durable resolution', async () => {
    const { broker, backend, admission, registry, output } = await harness();
    const request = {
      session: managedHandle,
      requestId,
      spec: spawnSpec(),
      waitMs: 0,
    };
    const opened = await broker.run(request);
    if (!opened.ok) throw opened.error;
    await waitUntil(() => backend.spawnInput !== null);
    const run = await broker.run(request);
    expect(run.ok).toBe(true);
    if (!run.ok) throw run.error;
    expect(run.value.status.workerIncarnation).toBe('w1');
    expect(admission.records.get(requestId)?.workerIncarnation).toBe('w1');
    await completeSuccess(backend, 'identity');
    await waitUntil(() => broker.diagnostics().finalized === 1);
    expect(admission.records.get(requestId)).toMatchObject({
      workerIncarnation: 'w1',
      reservationsReleased: true,
    });
    expect(registry.last()?.resolvedReleases).toBe(1);
    await broker.dispose();
    await output.close();
  });

  it('does not republish unchanged cleanup observations', async () => {
    const { broker, backend, output } = await harness();
    const run = await broker.run({
      session: managedHandle,
      requestId,
      spec: spawnSpec(),
      waitMs: 50,
    });
    if (!run.ok) throw run.error;
    await waitUntil(() => backend.spawnInput !== null);
    const pending: CleanupFacts = {
      scope: 'job',
      complete: false,
      certainty: 'uncertain',
      pending: ['owned'],
    };
    backend.spawnInput!.onCleanup(pending);
    await new Promise((resolve) => setTimeout(resolve, 10));
    const version = statusOf(broker, run.value.operation.operationId).version;
    for (let index = 0; index < 100; index++)
      backend.spawnInput!.onCleanup(pending);
    await new Promise((resolve) => setTimeout(resolve, 10));
    expect(statusOf(broker, run.value.operation.operationId).version).toBe(
      version,
    );
    await completeSuccess(backend, 'done');
    await waitUntil(() => broker.diagnostics().finalized === 1);
    await broker.dispose();
    await output.close();
  });

  it('ends a lost transport without depending on a future exit callback', async () => {
    const { broker, backend, output } = await harness();
    const run = await broker.run({
      session: managedHandle,
      requestId,
      spec: spawnSpec(),
      waitMs: 50,
    });
    if (!run.ok) throw run.error;
    await waitUntil(() => backend.spawnInput !== null);
    backend.spawnInput!.onFailure({
      code: 'NATIVE_ERROR',
      phase: 'running',
      certainty: 'proved',
      message: 'transport closed',
      retryable: false,
    });
    await waitUntil(() => broker.diagnostics().finalized === 1);
    expect(statusOf(broker, run.value.operation.operationId).terminal).toBe(
      'lost',
    );
    expect(backend.releaseCalls).toBeGreaterThan(0);
    await broker.dispose();
    await output.close();
  });

  it('runs a byte spawn, streams output and selects success on complete facts', async () => {
    const { broker, backend } = await harness();
    const run = await broker.run({
      session: managedHandle,
      requestId,
      spec: spawnSpec(),
      waitMs: 50,
    });
    expect(run.ok).toBe(true);
    if (!run.ok) {
      return;
    }
    const operationId = run.value.operation.operationId;
    expect(backend.allocations).toBe(1);
    // Launch preparation continues in the background after the run window, so
    // the dispatch this helper needs is waited for with the suite's budget.
    await waitUntil(() => backend.spawnInput !== null, 30_000);
    await completeSuccess(backend, 'hello');
    await waitUntil(() => statusOf(broker, operationId).terminal !== null);

    const status = statusOf(broker, operationId);
    expect(status.terminal).toBe('succeeded');
    expect(status.terminalCause).toEqual({
      kind: 'exited',
      exitCode: 0,
      signal: null,
      coreDump: false,
    });
    expect(status.outputComplete).toBe(true);
    expect(status.cleanupComplete).toBe(true);

    const read = await broker.read({
      session: managedHandle,
      selector: {
        operation: operationId,
        streamNumber: 1,
        direction: 'out',
      },
      cursor: 0,
      maxBytes: 16,
      decoder: 'utf-8',
    });
    expect(read.ok).toBe(true);
    if (read.ok) {
      expect(read.value.data).toBe('hello');
      expect(read.value.cursor).toBe(5);
    }
    const listed = broker.list({ session: managedHandle });
    expect(listed.ok).toBe(true);
    if (listed.ok) {
      expect(listed.value.operations).toHaveLength(1);
      expect(listed.value.operations[0]?.operationId).toBe(operationId);
    }
  });

  it('does not re-run a retained request ID', async () => {
    const { broker, backend } = await harness();
    const first = await broker.run({
      session: managedHandle,
      requestId,
      spec: spawnSpec(),
      waitMs: 30,
    });
    expect(first.ok).toBe(true);
    await completeSuccess(backend, 'x');
    await waitUntil(
      () =>
        first.ok &&
        statusOf(broker, first.value.operation.operationId).terminal !== null,
    );
    const second = await broker.run({
      session: managedHandle,
      requestId,
      spec: spawnSpec(),
      waitMs: 30,
    });
    expect(second.ok).toBe(true);
    if (first.ok && second.ok) {
      expect(second.value.operation.operationId).toBe(
        first.value.operation.operationId,
      );
    }
    expect(backend.allocations).toBe(1);
  });

  it('refuses unsupported kinds and a disconnected backend before a lease', async () => {
    const { broker, registry, backend } = await harness();
    const pipeline = await broker.run({
      session: managedHandle,
      requestId,
      spec: {
        kind: 'pipeline',
        stages: [{ program: process.execPath }],
        stdin: 'closed',
        completion: 'strict',
      },
      waitMs: 10,
    });
    expect(pipeline.ok).toBe(false);
    if (!pipeline.ok) {
      expect(pipeline.error.code).toBe('CAPABILITY_UNAVAILABLE');
    }
    const terminal = await broker.run({
      session: managedHandle,
      requestId,
      spec: spawnSpec({ mode: 'terminal' as unknown as 'bytes' }),
      waitMs: 10,
    });
    expect(terminal.ok).toBe(false);
    expect(registry.captures).toBe(0);
    expect(backend.allocations).toBe(0);

    const disabled = await harness({ byteSpawn: false });
    const refused = await disabled.broker.run({
      session: managedHandle,
      requestId,
      spec: spawnSpec(),
      waitMs: 10,
    });
    expect(refused.ok).toBe(false);
    if (!refused.ok) {
      expect(refused.error.code).toBe('CAPABILITY_UNAVAILABLE');
      expect(refused.error.capability).toBe('io.process.spawn');
    }
    expect(disabled.registry.captures).toBe(0);
  });

  it('replays an identical write and refuses a conflicting one', async () => {
    const { broker, backend } = await harness({ stdin: 'pipe' });
    const run = await broker.run({
      session: managedHandle,
      requestId,
      spec: spawnSpec({ stdin: 'pipe' }),
      waitMs: 50,
    });
    expect(run.ok).toBe(true);
    if (!run.ok) {
      return;
    }
    await waitUntil(() => backend.spawnInput !== null);
    const selector = {
      operation: run.value.operation.operationId,
      streamNumber: 3,
      direction: 'in' as const,
    };
    const first = await broker.write({
      session: managedHandle,
      selector,
      writeId: 'w1',
      offset: 0,
      bytes: new Uint8Array(Buffer.from('abcd')),
    });
    expect(first.ok).toBe(true);
    if (first.ok) {
      expect(first.value.acceptedBytes).toBe(4);
      expect(first.value.nextOffset).toBe(4);
      expect(first.value.replayed).toBe(false);
    }
    const replay = await broker.write({
      session: managedHandle,
      selector,
      writeId: 'w1',
      offset: 0,
      bytes: new Uint8Array(Buffer.from('abcd')),
    });
    expect(replay.ok).toBe(true);
    if (replay.ok) {
      expect(replay.value.replayed).toBe(true);
      expect(replay.value.acceptedBytes).toBe(4);
    }
    const conflict = await broker.write({
      session: managedHandle,
      selector,
      writeId: 'w1',
      offset: 0,
      bytes: new Uint8Array(Buffer.from('abce')),
    });
    expect(conflict.ok).toBe(false);
    if (!conflict.ok) {
      expect(conflict.error.code).toBe('REQUEST_CONFLICT');
    }
    expect(backend.writes).toHaveLength(1);
  });

  it('fences stdin at the exact offset and refuses later writes', async () => {
    const { broker, backend } = await harness({ stdin: 'pipe' });
    const run = await broker.run({
      session: managedHandle,
      requestId,
      spec: spawnSpec({ stdin: 'pipe' }),
      waitMs: 50,
    });
    if (!run.ok) {
      throw run.error;
    }
    await waitUntil(() => backend.spawnInput !== null);
    const selector = {
      operation: run.value.operation.operationId,
      streamNumber: 3,
      direction: 'in' as const,
    };
    await broker.write({
      session: managedHandle,
      selector,
      writeId: 'w1',
      offset: 0,
      bytes: new Uint8Array(Buffer.from('ab')),
    });
    const fenced = await broker.closeStdin({
      session: managedHandle,
      selector,
      finalOffset: 2,
    });
    expect(fenced.ok).toBe(true);
    if (fenced.ok) {
      expect(fenced.value.fence).toBe('queued');
    }
    const later = await broker.write({
      session: managedHandle,
      selector,
      writeId: 'w2',
      offset: 2,
      bytes: new Uint8Array(Buffer.from('c')),
    });
    expect(later.ok).toBe(false);
    if (!later.ok) {
      expect(later.error.code).toBe('STREAM_CLOSED');
    }
  });

  it('keeps the first terminal cause when cancel races a clean exit', async () => {
    const { broker, backend } = await harness();
    const run = await broker.run({
      session: managedHandle,
      requestId,
      spec: spawnSpec(),
      waitMs: 30,
    });
    if (!run.ok) {
      throw run.error;
    }
    await waitUntil(() => backend.spawnInput !== null);
    const cancel = await broker.cancel({
      session: managedHandle,
      operation: run.value.operation.operationId,
    });
    expect(cancel.ok).toBe(true);
    expect(backend.cancelRequested).toBe(true);
    await waitUntil(
      () => statusOf(broker, run.value.operation.operationId).terminal !== null,
    );
    backend.spawnInput?.onExit({
      exitCode: 0,
      signal: null,
      atNativeMs: 2_000,
      certainty: 'proved',
    });
    const status = statusOf(broker, run.value.operation.operationId);
    expect(status.terminal).toBe('cancelled');
  });

  it('selects a native deadline as timed out', async () => {
    const { broker, backend } = await harness();
    const run = await broker.run({
      session: managedHandle,
      requestId,
      spec: spawnSpec(),
      waitMs: 30,
    });
    if (!run.ok) {
      throw run.error;
    }
    await waitUntil(() => backend.spawnInput !== null);
    backend.spawnInput?.onDeadline(1_500);
    await waitUntil(
      () => statusOf(broker, run.value.operation.operationId).terminal !== null,
    );
    const status = statusOf(broker, run.value.operation.operationId);
    expect(status.terminal).toBe('timed_out');
    expect(status.terminalCause).toEqual({ kind: 'deadline' });
  });

  it('records a launch failure as a retained terminal record', async () => {
    const { broker, backend } = await harness();
    backend.launchFails = true;
    const run = await broker.run({
      session: managedHandle,
      requestId,
      spec: spawnSpec(),
      waitMs: 50,
    });
    if (!run.ok) {
      throw run.error;
    }
    await waitUntil(
      () => statusOf(broker, run.value.operation.operationId).terminal !== null,
    );
    const status = statusOf(broker, run.value.operation.operationId);
    expect(status.terminal).toBe('failed');
    expect(status.terminalCause?.kind).toBe('launch-failure');
  });

  it('keeps an identical retry after a config change and refuses an unknown session before retained success', async () => {
    const { broker, registry, backend } = await harness();
    const first = await broker.run({
      session: managedHandle,
      requestId,
      spec: spawnSpec(),
      waitMs: 30,
    });
    expect(first.ok).toBe(true);
    await completeSuccess(backend, 'x');
    await waitUntil(
      () =>
        first.ok &&
        statusOf(broker, first.value.operation.operationId).terminal !== null,
    );
    // A different inherited environment must not change the caller hash; the
    // durable record answers the identical retry.
    registry.captureEnv = { PATH: '/different/bin', EXTRA: '1' };
    registry.captureCwd = join(process.cwd(), 'elsewhere');
    const retry = await broker.run({
      session: managedHandle,
      requestId,
      spec: spawnSpec(),
      waitMs: 30,
    });
    expect(retry.ok).toBe(true);
    expect(backend.allocations).toBe(1);

    // A removed session is unknown; retained data never waives existence.
    registry.retired = true;
    const unknown = await broker.run({
      session: managedHandle,
      requestId,
      spec: spawnSpec(),
      waitMs: 30,
    });
    expect(unknown.ok).toBe(false);
    if (!unknown.ok) {
      expect(unknown.error.code).toBe('SESSION_UNKNOWN');
    }
    expect(backend.allocations).toBe(1);

    registry.retired = false;
    const changed = await broker.run({
      session: managedHandle,
      requestId,
      spec: spawnSpec({ args: ['--different'] }),
      waitMs: 30,
    });
    expect(changed.ok).toBe(false);
    if (!changed.ok) {
      expect(changed.error.code).toBe('REQUEST_CONFLICT');
    }
  });

  it('returns REQUEST_CONFLICT for a cross-owner request ID', async () => {
    const { broker, admission, backend } = await harness();
    const first = await broker.run({
      session: managedHandle,
      requestId,
      spec: spawnSpec(),
      waitMs: 30,
    });
    expect(first.ok).toBe(true);
    await completeSuccess(backend, 'x');
    await waitUntil(
      () =>
        first.ok &&
        statusOf(broker, first.value.operation.operationId).terminal !== null,
    );
    const stored = admission.records.get(requestId);
    if (stored === undefined || stored.owner === null) {
      throw new Error('missing record');
    }
    admission.records.set(requestId, {
      ...stored,
      owner: { ...stored.owner, sessionId: 'another-session' },
    });
    const crossOwner = await broker.run({
      session: managedHandle,
      requestId,
      spec: spawnSpec(),
      waitMs: 30,
    });
    expect(crossOwner.ok).toBe(false);
    if (!crossOwner.ok) {
      expect(crossOwner.error.code).toBe('REQUEST_CONFLICT');
    }
  });

  it('does not dispatch or launch when admission loses to a retained race', async () => {
    const seed = await harness();
    const seedRun = await seed.broker.run({
      session: managedHandle,
      requestId: 'r1.1700000000000.' + 'c'.repeat(32),
      spec: spawnSpec(),
      waitMs: 30,
    });
    if (!seedRun.ok) {
      throw seedRun.error;
    }
    const winnerStatus = statusOf(
      seed.broker,
      seedRun.value.operation.operationId,
    );
    await completeSuccess(seed.backend, 'x');

    const { broker, registry, backend, admission } = await harness({
      admitMode: 'retained',
    });
    admission.records.set(requestId, {
      ...record({
        requestId,
        version: 3,
        phase: 'terminal',
        lookup: { lookupKind: 'operation', operation: winnerStatus },
      }),
      canonicalHash: callerHash(managedHandle, requestId, spawnSpec()),
    });
    // Simulate a concurrent commit landing between the broker's durable lookup
    // and its admission attempt.
    admission.hideLookupOnce = true;
    const outcome = await broker.run({
      session: managedHandle,
      requestId,
      spec: spawnSpec(),
      waitMs: 50,
    });
    expect(outcome.ok).toBe(true);
    const lease = registry.last();
    expect(lease?.dispatched).toBe(false);
    expect(backend.spawnInput).toBeNull();
    // The retained-race rollback releases the losing lease from the launch
    // continuation, so the run window is not when it happens.
    await waitUntil(() => backend.releaseCalls > 0);
    expect(backend.releaseCalls).toBeGreaterThan(0);
    expect(broker.diagnostics().retained).toBe(0);
  });

  it('keeps an uncertain admission pinned without a transition or rollback', async () => {
    const { broker, registry, backend, admission } = await harness({
      admitMode: 'uncertain',
    });
    const outcome = await broker.run({
      session: managedHandle,
      requestId,
      spec: spawnSpec(),
      waitMs: 50,
    });
    expect(outcome.ok).toBe(true);
    if (outcome.ok) {
      await waitUntil(
        () =>
          statusOf(broker, outcome.value.operation.operationId).terminal ===
          'lost',
      );
    }
    const lease = registry.last();
    expect(lease?.rolledBack).toBe(false);
    expect(backend.spawnInput).toBeNull();
    expect(admission.transitionCalls).toBe(0);
    expect(broker.diagnostics().retained).toBe(1);
    const listed = broker.list({ session: managedHandle });
    expect(listed.ok).toBe(true);
    if (listed.ok) {
      expect(listed.value.operations[0]?.terminal).toBe('lost');
    }
  });

  it('commits teardown early but resolves only after proved cleanup', async () => {
    const { broker, registry, backend } = await harness();
    backend.cleanupFacts = {
      scope: 'job',
      complete: true,
      certainty: 'proved',
      pending: [],
    };
    backend.releaseFacts = {
      scope: 'job',
      complete: false,
      certainty: 'uncertain',
      pending: ['op'],
    };
    const run = await broker.run({
      session: managedHandle,
      requestId,
      spec: spawnSpec(),
      waitMs: 30,
    });
    if (!run.ok) {
      throw run.error;
    }
    await completeSuccess(backend, 'x');
    await waitUntil(
      () => statusOf(broker, run.value.operation.operationId).terminal !== null,
    );
    await new Promise((resolve) => setTimeout(resolve, 60));
    const lease = registry.last();
    expect(lease?.released).toBe(false);
    expect(statusOf(broker, run.value.operation.operationId).terminal).toBe(
      'succeeded',
    );
    expect(broker.diagnostics().finalized).toBe(0);
    expect(broker.diagnostics().outstandingCleanup).toEqual([
      {
        operationId: run.value.operation.operationId,
        facts: {
          scope: 'job',
          complete: false,
          certainty: 'uncertain',
          pending: ['op'],
        },
      },
    ]);
  });

  it('keeps the operation non-terminal when cleanup is never proved within the objective', async () => {
    const { broker, backend } = await harness({
      limitOverrides: { cancellation: { cleanupObjectiveMs: 40 } },
    });
    backend.cleanupFacts = {
      scope: 'job',
      complete: false,
      certainty: 'uncertain',
      pending: ['op'],
    };
    const run = await broker.run({
      session: managedHandle,
      requestId,
      spec: spawnSpec(),
      waitMs: 30,
    });
    if (!run.ok) {
      throw run.error;
    }
    await completeSuccess(backend, 'x');
    // Nothing is lost: the operation stays non-terminal and queryable while its
    // cleanup is unproved, past the cancellation objective.
    await new Promise((resolve) => setTimeout(resolve, 150));
    const held = statusOf(broker, run.value.operation.operationId);
    expect(held.terminal).toBeNull();
    expect(held.cleanupComplete).toBe(false);
    // A cancel wins.
    const cancelled = await broker.cancel({
      session: managedHandle,
      operation: run.value.operation.operationId,
    });
    expect(cancelled.ok).toBe(true);
    await waitUntil(
      () => statusOf(broker, run.value.operation.operationId).terminal !== null,
      2_000,
    );
    expect(statusOf(broker, run.value.operation.operationId).terminal).toBe(
      'cancelled',
    );
  });

  it('resolves a failed operation after sink closure is proved, exactly once', async () => {
    const closeScript: Array<{ complete: boolean; pending: StreamRef[] }> = [];
    const holder: {
      current: { store: OutputStore; closeCalls: () => number } | null;
    } = { current: null };
    const { broker, registry, backend, admission } = await harness({
      wrapStore: (real) => {
        const wrapped = scriptedCloseStore(real, closeScript);
        holder.current = wrapped;
        return wrapped.store;
      },
    });
    const run = await broker.run({
      session: managedHandle,
      requestId,
      spec: spawnSpec(),
      waitMs: 30,
    });
    if (!run.ok) {
      throw run.error;
    }
    await waitUntil(() => backend.spawnInput !== null);
    const input = backend.spawnInput as SpawnInput;
    // A batch beyond the declared bound makes the capture sticky-failed.
    const rejected = await input.onOutput('stdout', {
      offset: 0,
      bytes: new Uint8Array(70_000),
      observation: null,
    });
    expect(rejected.error).not.toBeNull();
    input.onProducerEnd('stdout', { kind: 'eof', finalOffset: 0 });
    input.onProducerEnd('stderr', { kind: 'eof', finalOffset: 0 });
    input.onExit({
      exitCode: 0,
      signal: null,
      atNativeMs: 2_000,
      certainty: 'proved',
    });
    await waitUntil(
      () => statusOf(broker, run.value.operation.operationId).terminal !== null,
    );
    expect(statusOf(broker, run.value.operation.operationId).terminal).toBe(
      'failed',
    );

    // First close is pending, the retry proves closure.
    closeScript.push(
      {
        complete: false,
        pending: [
          {
            owner,
            workerIncarnation: 'w1',
            operationId: run.value.operation.operationId,
            endpointId: null,
            streamNumber: 1,
            kind: 'process-stdout',
            direction: 'out',
            media: 'bytes',
            halfClose: 'supported',
            finalOffset: null,
          },
        ],
      },
      { complete: true, pending: [] },
    );
    await waitUntil(() => broker.diagnostics().finalized === 1, 3_000);
    expect(holder.current?.closeCalls() ?? 0).toBeGreaterThanOrEqual(2);
    expect(registry.last()?.resolvedReleases).toBe(1);
    expect(statusOf(broker, run.value.operation.operationId).terminal).toBe(
      'failed',
    );
    expect(
      admission.transitionKinds.filter((kind) => kind === 'resolve'),
    ).toHaveLength(1);
  });

  it('deduplicates concurrent pending requests before a durable record exists', async () => {
    const { broker, registry, admission } = await harness();
    let openLookup: () => void = () => undefined;
    admission.lookupGate = new Promise<void>((resolve) => {
      openLookup = resolve;
    });
    const first = broker.run({
      session: managedHandle,
      requestId,
      spec: spawnSpec(),
      waitMs: 30,
    });
    const second = broker.run({
      session: managedHandle,
      requestId,
      spec: spawnSpec(),
      waitMs: 30,
    });
    openLookup();
    const [left, right] = await Promise.all([first, second]);
    expect(left.ok).toBe(true);
    expect(right.ok).toBe(true);
    if (left.ok && right.ok) {
      expect(left.value.operation.operationId).toBe(
        right.value.operation.operationId,
      );
    }
    expect(registry.captures).toBe(1);
  });

  it('refuses a different caller hash while the request is still provisional', async () => {
    const { broker, admission } = await harness();
    let openLookup: () => void = () => undefined;
    admission.lookupGate = new Promise<void>((resolve) => {
      openLookup = resolve;
    });
    const first = broker.run({
      session: managedHandle,
      requestId,
      spec: spawnSpec(),
      waitMs: 30,
    });
    openLookup();
    const started = await first;
    expect(started.ok).toBe(true);
    const conflict = await broker.run({
      session: managedHandle,
      requestId,
      spec: spawnSpec({ args: ['--different'] }),
      waitMs: 10,
    });
    expect(conflict.ok).toBe(false);
    if (!conflict.ok) {
      expect(conflict.error.code).toBe('REQUEST_CONFLICT');
    }
  });

  it('does not create an owner when a cell settles during the request lookup', async () => {
    const { broker, registry, admission } = await harness();
    let openLookup!: () => void;
    admission.lookupGate = new Promise<void>((resolve) => {
      openLookup = resolve;
    });
    let active = true;
    const references: string[] = [];
    const pending = broker.run({
      session: managedHandle,
      requestId,
      spec: spawnSpec(),
      waitMs: 30,
      origin: {
        isActive: () => active,
        onOperation: (ref) => references.push(ref.operationId),
      },
    });
    active = false;
    openLookup();
    expect(await pending).toMatchObject({
      ok: false,
      error: { code: 'SESSION_RESET' },
    });
    expect(registry.captures).toBe(0);
    expect(references).toEqual([]);
    expect(broker.diagnostics().retained).toBe(0);
  });

  it('publishes a cell operation reference before asynchronous launch preparation', async () => {
    const { broker, registry } = await harness();
    let openAcquire!: () => void;
    registry.acquireGate = new Promise<void>((resolve) => {
      openAcquire = resolve;
    });
    const references: string[] = [];
    const pending = broker.run({
      session: managedHandle,
      requestId,
      spec: spawnSpec(),
      waitMs: 30,
      origin: {
        isActive: () => true,
        onOperation: (ref) => references.push(ref.operationId),
      },
    });
    await waitUntil(() => references.length === 1, 1000);
    const result = await pending;
    expect(result.ok).toBe(true);
    if (result.ok)
      expect(references).toEqual([result.value.operation.operationId]);
    openAcquire();
  });

  it('does not create an owner when disposal lands during a blocked lookup', async () => {
    const { broker, registry, admission } = await harness();
    let openLookup: () => void = () => undefined;
    admission.lookupGate = new Promise<void>((resolve) => {
      openLookup = resolve;
    });
    const pending = broker.run({
      session: managedHandle,
      requestId,
      spec: spawnSpec(),
      waitMs: 30,
    });
    const disposal = await broker.dispose();
    expect(disposal.released).toBe(0);
    openLookup();
    const outcome = await pending;
    expect(outcome.ok).toBe(false);
    if (!outcome.ok) {
      expect(outcome.error.code).toBe('OPERATION_TERMINAL');
    }
    expect(registry.captures).toBe(0);
    expect(broker.diagnostics().retained).toBe(0);
  });

  it('does not launch when disposal lands during a blocked acquire', async () => {
    const { broker, registry, backend } = await harness({
      limitOverrides: { cancellation: { cleanupObjectiveMs: 40 } },
    });
    let openAcquire: () => void = () => undefined;
    registry.acquireGate = new Promise<void>((resolve) => {
      openAcquire = resolve;
    });
    const pending = broker.run({
      session: managedHandle,
      requestId,
      spec: spawnSpec(),
      waitMs: 0,
    });
    const runOutcome = await pending;
    expect(runOutcome.ok).toBe(true);
    const disposal = await broker.dispose();
    expect(disposal.released).toBe(0);
    openAcquire();
    await new Promise((resolve) => setTimeout(resolve, 80));
    expect(backend.spawnInput).toBeNull();
    expect(registry.last()?.dispatched).toBe(false);
    expect(broker.diagnostics().pendingBootstrap).toBe(0);
    expect(broker.diagnostics().retained).toBe(0);
  });

  it('commits and resolves a cancel that lands while admission is provisional', async () => {
    const { broker, registry, backend, admission } = await harness();
    let openAdmit: () => void = () => undefined;
    registry.admitGate = new Promise<void>((resolve) => {
      openAdmit = resolve;
    });
    const run = await broker.run({
      session: managedHandle,
      requestId,
      spec: spawnSpec(),
      waitMs: 0,
    });
    expect(run.ok).toBe(true);
    if (!run.ok) throw run.error;
    const operationId = run.value.operation.operationId;
    // The claim and streams exist, but admission is still blocked: the cancel
    // lands before any durable record.
    await waitUntil(() => backend.allocations > 0, 1_000);
    const cancelled = await broker.cancel({
      session: managedHandle,
      operation: operationId,
    });
    expect(cancelled.ok).toBe(true);
    openAdmit();
    await waitUntil(
      () => admission.transitionKinds.includes('terminal'),
      2_000,
    );
    await waitUntil(
      () => statusOf(broker, operationId).resolved !== null,
      2_000,
    );
    expect(admission.records.get(requestId)?.phase).toBe('terminal');
    await new Promise((resolve) => setTimeout(resolve, 250));

    const status = statusOf(broker, operationId);
    expect(status.terminal).toBe('cancelled');
    expect(status.resolved).not.toBeNull();
    expect(
      admission.transitionKinds.filter((kind) => kind === 'terminal'),
    ).toHaveLength(1);
    expect(
      admission.transitionKinds.filter((kind) => kind === 'resolve'),
    ).toHaveLength(1);
    expect(backend.spawnInput).toBeNull();
    expect(registry.last()?.dispatched).toBe(false);

    const disposal = await broker.dispose();
    expect(disposal.pending).toEqual([]);
    expect(disposal.released).toBe(1);
  });

  it('returns within the observation window even before preparation finishes', async () => {
    const { broker, backend } = await harness();
    const started = Date.now();
    const run = await broker.run({
      session: managedHandle,
      requestId,
      spec: spawnSpec(),
      waitMs: 0,
    });
    const elapsed = Date.now() - started;
    expect(run.ok).toBe(true);
    expect(elapsed).toBeLessThan(1_000);
    if (run.ok) {
      expect(run.value.status.state).toBe('queued');
      expect(run.value.status.streams).toEqual([]);
    }
    await waitUntil(() => backend.spawnInput !== null);
    if (run.ok) {
      expect(statusOf(broker, run.value.operation.operationId).state).toBe(
        'running',
      );
    }
  });

  it('cancels live entries on dispose, resolves proved owners and refuses fresh intake', async () => {
    const { broker, backend, registry } = await harness();
    const finished = await broker.run({
      session: managedHandle,
      requestId: 'r1.1700000000000.' + 'd'.repeat(32),
      spec: spawnSpec(),
      waitMs: 30,
    });
    if (!finished.ok) {
      throw finished.error;
    }
    await completeSuccess(backend, 'x');
    await waitUntil(() => broker.diagnostics().finalized === 1);

    backend.spawnInput = null;
    const live = await broker.run({
      session: managedHandle,
      requestId: 'r1.1700000000000.' + 'e'.repeat(32),
      spec: spawnSpec(),
      waitMs: 30,
    });
    if (!live.ok) {
      throw live.error;
    }
    await waitUntil(() => backend.spawnInput !== null);

    const first = await broker.dispose();
    expect(first.released).toBe(2);
    expect(first.pending).toEqual([]);
    expect(broker.diagnostics().retained).toBe(0);
    expect(registry.last()?.resolvedReleases).toBe(1);
    expect(broker.diagnostics().closing).toBe(true);

    const second = await broker.dispose();
    expect(second.released).toBe(0);
    expect(second.pending).toEqual([]);

    const refused = await broker.run({
      session: managedHandle,
      requestId: 'r1.1700000000000.' + 'f'.repeat(32),
      spec: spawnSpec(),
      waitMs: 10,
    });
    expect(refused.ok).toBe(false);
    if (!refused.ok) {
      expect(refused.error.code).toBe('OPERATION_TERMINAL');
    }
    expect(registry.captures).toBe(2);
  });

  it('retains unresolved bootstrap claims until a later release proves complete', async () => {
    const seed = await harness();
    const seedRun = await seed.broker.run({
      session: managedHandle,
      requestId: 'r1.1700000000000.' + '9'.repeat(32),
      spec: spawnSpec(),
      waitMs: 30,
    });
    if (!seedRun.ok) {
      throw seedRun.error;
    }
    const winnerStatus = statusOf(
      seed.broker,
      seedRun.value.operation.operationId,
    );
    await completeSuccess(seed.backend, 'x');

    const { broker, backend, admission } = await harness({
      admitMode: 'retained',
    });
    backend.releaseSequence = [
      {
        scope: 'job',
        complete: false,
        certainty: 'uncertain',
        pending: ['op'],
      },
      {
        scope: 'job',
        complete: false,
        certainty: 'uncertain',
        pending: ['op'],
      },
      { scope: 'job', complete: true, certainty: 'proved', pending: [] },
    ];
    admission.records.set(requestId, {
      ...record({
        requestId,
        version: 3,
        phase: 'terminal',
        lookup: { lookupKind: 'operation', operation: winnerStatus },
      }),
      canonicalHash: callerHash(managedHandle, requestId, spawnSpec()),
    });
    admission.hideLookupOnce = true;
    const outcome = await broker.run({
      session: managedHandle,
      requestId,
      spec: spawnSpec(),
      waitMs: 50,
    });
    expect(outcome.ok).toBe(true);
    await waitUntil(() => broker.diagnostics().pendingBootstrap === 1);
    const before = broker.diagnostics().outstandingCleanup;
    expect(before[0]?.facts.complete).toBe(false);

    broker.reconcile();
    await waitUntil(() => broker.diagnostics().pendingBootstrap === 0);
    expect(backend.releaseCalls).toBeGreaterThanOrEqual(2);
  });

  it('lets a fresh proved cleanup clear earlier uncertainty', async () => {
    const { broker, backend } = await harness();
    const run = await broker.run({
      session: managedHandle,
      requestId,
      spec: spawnSpec(),
      waitMs: 30,
    });
    if (!run.ok) {
      throw run.error;
    }
    await waitUntil(() => backend.spawnInput !== null);
    const input = backend.spawnInput as SpawnInput;
    input.onCleanup({
      scope: 'job',
      complete: true,
      certainty: 'proved',
      pending: [],
    });
    await waitUntil(
      () => statusOf(broker, run.value.operation.operationId).cleanupComplete,
    );
    input.onCleanup({
      scope: 'job',
      complete: false,
      certainty: 'uncertain',
      pending: ['late'],
    });
    await waitUntil(
      () => !statusOf(broker, run.value.operation.operationId).cleanupComplete,
    );
    expect(
      statusOf(broker, run.value.operation.operationId).cleanupCertainty,
    ).toBe('uncertain');
    input.onCleanup({
      scope: 'job',
      complete: true,
      certainty: 'proved',
      pending: [],
    });
    await waitUntil(
      () => statusOf(broker, run.value.operation.operationId).cleanupComplete,
    );
    expect(
      statusOf(broker, run.value.operation.operationId).cleanupCertainty,
    ).toBe('proved');
  });

  it('explains a resolvable spawn without launching and refuses a missing executable', async () => {
    const { broker, registry, backend } = await harness();
    const explained = await broker.explain({
      session: managedHandle,
      spec: spawnSpec({ program: process.execPath, args: ['--version'] }),
    });
    expect(explained.ok).toBe(true);
    if (explained.ok) {
      expect(explained.value.kind).toBe('spawn');
      expect(explained.value.budgets.deadlineAt).toBeNull();
      expect(explained.value.budgets.deadlineMs).toBeGreaterThan(0);
      expect(explained.value.program).toBe(process.execPath);
      expect(explained.value.argv).toEqual(['--version']);
      expect(explained.value.argvParser).toBe(
        process.platform === 'win32' ? 'crt' : 'direct-exec',
      );
    }
    expect(registry.last()).toBeUndefined();
    expect(registry.captures).toBe(0);
    expect(backend.spawnInput).toBeNull();

    const missing = await broker.explain({
      session: managedHandle,
      spec: spawnSpec({ program: 'definitely-not-a-real-executable' }),
    });
    expect(missing.ok).toBe(false);
    if (!missing.ok) {
      expect(missing.error.code).toBe('PROGRAM_NOT_FOUND');
    }
  });

  it('expires retained entries and disposes owned claims', async () => {
    const { broker, admission, backend } = await harness({
      limitOverrides: { records: { completedRetentionMs: 50 } },
    });
    const run = await broker.run({
      session: managedHandle,
      requestId,
      spec: spawnSpec(),
      waitMs: 30,
    });
    if (!run.ok) {
      throw run.error;
    }
    await completeSuccess(backend, 'x');
    await waitUntil(() => broker.diagnostics().finalized === 1);
    admission.now += 100;
    const reconciled = await broker.reconcile();
    expect(reconciled.expired).toBe(1);
    expect(reconciled.retained).toBe(0);

    backend.spawnInput = null;
    const second = await broker.run({
      session: managedHandle,
      requestId: 'r1.1700000000000.' + 'b'.repeat(32),
      spec: spawnSpec(),
      waitMs: 30,
    });
    expect(second.ok).toBe(true);
    await completeSuccess(backend, 'y');
    await waitUntil(() => broker.diagnostics().finalized === 1);
    const disposed = await broker.dispose();
    expect(disposed.released).toBe(1);
    expect(broker.diagnostics().retained).toBe(0);
  });

  it('does not report success while a required producer end is missing', async () => {
    const { broker, backend } = await harness();
    const run = await broker.run({
      session: managedHandle,
      requestId,
      spec: spawnSpec(),
      waitMs: 30,
    });
    if (!run.ok) {
      throw run.error;
    }
    await waitUntil(() => backend.spawnInput !== null);
    const input = backend.spawnInput as SpawnInput;
    await input.onOutput('stdout', {
      offset: 0,
      bytes: new Uint8Array(Buffer.from('x')),
      observation: null,
    });
    input.onProducerEnd('stdout', { kind: 'eof', finalOffset: 1 });
    input.onExit({
      exitCode: 0,
      signal: null,
      atNativeMs: 2_000,
      certainty: 'proved',
    });
    await new Promise((resolve) => setTimeout(resolve, 50));
    expect(
      statusOf(broker, run.value.operation.operationId).terminal,
    ).toBeNull();
  });

  it('refuses cell lifetime without a host completion signal', async () => {
    const { broker, backend } = await harness();
    const absent = await broker.run({
      session: managedHandle,
      requestId,
      spec: spawnSpec({ lifetime: 'cell' }),
      waitMs: 30,
    });
    expect(absent).toMatchObject({
      ok: false,
      error: { code: 'CAPABILITY_UNAVAILABLE' },
    });
    const withoutCompletion = await broker.run({
      session: managedHandle,
      requestId: `${requestId.slice(0, -1)}b`,
      spec: spawnSpec({ lifetime: 'cell' }),
      waitMs: 30,
      origin: { isActive: () => true, onOperation: () => undefined },
    });
    expect(withoutCompletion).toMatchObject({
      ok: false,
      error: { code: 'CAPABILITY_UNAVAILABLE' },
    });
    expect(backend.spawnInput).toBeNull();
  });

  it('reports cell lifetime only while the host binds the evaluation', async () => {
    const { broker, backend, output } = await harness();
    const completion = new AbortController();
    const run = await broker.run({
      session: managedHandle,
      requestId,
      spec: spawnSpec({ lifetime: 'cell' }),
      waitMs: 50,
      origin: {
        isActive: () => true,
        completion: completion.signal,
        onOperation: () => undefined,
      },
    });
    if (!run.ok) throw run.error;
    expect(run.value.status.lifetime).toBe('cell');
    expect(run.value.operation.lifetime).toBe('cell');
    expect(getEventListeners(completion.signal, 'abort')).toHaveLength(1);
    completion.abort();
    // The abort listener publishes the cancellation, which is asynchronous when
    // the admission continuation still owns the terminal, so poll for it.
    await waitUntil(
      () => statusOf(broker, run.value.operation.operationId).terminal !== null,
    );
    expect(statusOf(broker, run.value.operation.operationId).terminal).toBe(
      'cancelled',
    );
    expect(backend.cancelRequested).toBe(true);
    await broker.dispose();
    await output.close();
  });

  it('withdraws a cell operation that never reaches a native claim', async () => {
    const { broker, registry, backend, output } = await harness();
    let releaseAcquire: () => void = () => undefined;
    registry.acquireGate = new Promise<void>((resolve) => {
      releaseAcquire = resolve;
    });
    const completion = new AbortController();
    const run = await broker.run({
      session: managedHandle,
      requestId,
      spec: spawnSpec({ lifetime: 'cell' }),
      waitMs: 0,
      origin: {
        isActive: () => true,
        completion: completion.signal,
        onOperation: () => undefined,
      },
    });
    if (!run.ok) throw run.error;
    expect(run.value.status.terminal).toBeNull();
    completion.abort();
    releaseAcquire();
    await waitUntil(() => registry.last()?.rolledBack === true);
    expect(backend.allocations).toBe(0);
    expect(backend.spawnInput).toBeNull();
    expect(registry.last()?.dispatched).toBe(false);
    await broker.dispose();
    await output.close();
  });

  it('cancels a cell operation that crosses durable admission before dispatch', async () => {
    const { broker, registry, backend, admission, output } = await harness();
    let releaseDispatch: () => void = () => undefined;
    registry.dispatchGate = new Promise<void>((resolve) => {
      releaseDispatch = resolve;
    });
    const completion = new AbortController();
    const run = await broker.run({
      session: managedHandle,
      requestId,
      spec: spawnSpec({ lifetime: 'cell' }),
      waitMs: 0,
      origin: {
        isActive: () => true,
        completion: completion.signal,
        onOperation: () => undefined,
      },
    });
    if (!run.ok) throw run.error;
    await waitUntil(
      () => admission.records.get(requestId)?.phase === 'admitted',
    );
    completion.abort();
    expect(statusOf(broker, run.value.operation.operationId).terminal).toBe(
      'cancelled',
    );
    releaseDispatch();
    await new Promise((resolve) => setTimeout(resolve, 50));
    expect(backend.spawnInput).toBeNull();
    expect(registry.last()?.dispatched).toBe(true);
    const terminal = statusOf(broker, run.value.operation.operationId);
    expect(terminal.terminal).toBe('cancelled');
    expect(terminal.terminalCause?.kind).toBe('cancelled');
    await broker.dispose();
    await output.close();
  });

  it('keeps a session operation running when the originating cell completes', async () => {
    const { broker, backend, output } = await harness();
    const completion = new AbortController();
    const run = await broker.run({
      session: managedHandle,
      requestId,
      spec: spawnSpec(),
      waitMs: 50,
      origin: {
        isActive: () => true,
        completion: completion.signal,
        onOperation: () => undefined,
      },
    });
    if (!run.ok) throw run.error;
    expect(run.value.status.lifetime).toBe('session');
    expect(getEventListeners(completion.signal, 'abort')).toHaveLength(0);
    await waitUntil(() => backend.spawnInput !== null);
    completion.abort();
    await new Promise((resolve) => setTimeout(resolve, 20));
    expect(
      statusOf(broker, run.value.operation.operationId).terminal,
    ).toBeNull();
    expect(backend.cancelRequested).toBe(false);
    await completeSuccess(backend, 'session work');
    await waitUntil(
      () => statusOf(broker, run.value.operation.operationId).terminal !== null,
    );
    expect(statusOf(broker, run.value.operation.operationId).terminal).toBe(
      'succeeded',
    );
    await broker.dispose();
    await output.close();
  });

  it('resolves a later cell without retying the retained cell operation', async () => {
    const { broker, registry, backend, output } = await harness();
    const firstCell = new AbortController();
    const run = await broker.run({
      session: managedHandle,
      requestId,
      spec: spawnSpec({ lifetime: 'cell' }),
      waitMs: 50,
      origin: {
        isActive: () => true,
        completion: firstCell.signal,
        onOperation: () => undefined,
      },
    });
    if (!run.ok) throw run.error;
    const operationId = run.value.operation.operationId;
    await waitUntil(() => backend.spawnInput !== null);
    const secondCell = new AbortController();
    const retry = await broker.run({
      session: managedHandle,
      requestId,
      spec: spawnSpec({ lifetime: 'cell' }),
      waitMs: 30,
      origin: {
        isActive: () => true,
        completion: secondCell.signal,
        onOperation: () => undefined,
      },
    });
    if (!retry.ok) throw retry.error;
    expect(retry.value.operation.operationId).toBe(operationId);
    const captures = registry.captures;
    secondCell.abort();
    await new Promise((resolve) => setTimeout(resolve, 20));
    expect(statusOf(broker, operationId).terminal).toBeNull();
    expect(backend.cancelRequested).toBe(false);
    expect(registry.captures).toBe(captures);
    firstCell.abort();
    expect(statusOf(broker, operationId).terminal).toBe('cancelled');
    const thirdCell = new AbortController();
    const completed = await broker.run({
      session: managedHandle,
      requestId,
      spec: spawnSpec({ lifetime: 'cell' }),
      waitMs: 30,
      origin: {
        isActive: () => true,
        completion: thirdCell.signal,
        onOperation: () => undefined,
      },
    });
    if (!completed.ok) throw completed.error;
    expect(completed.value.operation.operationId).toBe(operationId);
    expect(completed.value.status.terminal).toBe('cancelled');
    expect(completed.value.status.lifetime).toBe('cell');
    expect(registry.captures).toBe(captures);
    await broker.dispose();
    await output.close();
  });

  it('requests cleanup for terminal work when the cell completes first', async () => {
    const { broker, backend, output } = await harness({
      wrapStore: (store) =>
        scriptedCloseStore(
          store,
          Array.from({ length: 20 }, () => ({ complete: false, pending: [] })),
        ).store,
    });
    const incomplete = {
      scope: 'job' as const,
      complete: false,
      certainty: 'uncertain' as const,
      pending: ['owned'],
    };
    backend.cleanupFacts = incomplete;
    backend.releaseFacts = incomplete;
    const completion = new AbortController();
    const run = await broker.run({
      session: managedHandle,
      requestId,
      spec: spawnSpec({ lifetime: 'cell' }),
      waitMs: 50,
      origin: {
        isActive: () => true,
        completion: completion.signal,
        onOperation: () => undefined,
      },
    });
    if (!run.ok) throw run.error;
    const operationId = run.value.operation.operationId;
    await waitUntil(() => backend.spawnInput !== null);
    const input = backend.spawnInput as SpawnInput;
    input.onDeadline(1_500);
    expect(statusOf(broker, operationId).terminal).toBe('timed_out');
    expect(getEventListeners(completion.signal, 'abort')).toHaveLength(1);
    completion.abort();
    expect(backend.cancelRequested).toBe(true);
    const terminal = statusOf(broker, operationId);
    expect(terminal.terminal).toBe('timed_out');
    expect(terminal.terminalCause?.kind).toBe('deadline');
    expect(terminal.cleanupComplete).toBe(false);
    await broker.dispose();
    await output.close();
  });

  it('detaches the cell listener once resolution is complete', async () => {
    const { broker, backend, output } = await harness();
    const completion = new AbortController();
    const run = await broker.run({
      session: managedHandle,
      requestId,
      spec: spawnSpec({ lifetime: 'cell' }),
      waitMs: 50,
      origin: {
        isActive: () => true,
        completion: completion.signal,
        onOperation: () => undefined,
      },
    });
    if (!run.ok) throw run.error;
    expect(getEventListeners(completion.signal, 'abort')).toHaveLength(1);
    await completeSuccess(backend, 'finished');
    await waitUntil(
      () => getEventListeners(completion.signal, 'abort').length === 0,
    );
    completion.abort();
    await new Promise((resolve) => setTimeout(resolve, 20));
    expect(backend.cancelRequested).toBe(false);
    await broker.dispose();
    await output.close();
  });

  it('commits a requested cancellation before a synchronous teardown outcome', async () => {
    const { broker, backend, output } = await harness();
    const run = await broker.run({
      session: managedHandle,
      requestId,
      spec: spawnSpec(),
      waitMs: 50,
    });
    if (!run.ok) throw run.error;
    await waitUntil(() => backend.spawnInput !== null);
    const input = backend.spawnInput as SpawnInput;
    backend.cancel = async () => {
      backend.cancelRequested = true;
      input.onProducerEnd('stdout', {
        kind: 'forced-close',
        observedOffset: 0,
        cause: 'stream-reset',
      });
    };
    const cancelled = await broker.cancel({
      session: managedHandle,
      operation: run.value.operation.operationId,
    });
    expect(cancelled.ok).toBe(true);
    const status = statusOf(broker, run.value.operation.operationId);
    expect(status.terminal).toBe('cancelled');
    const cause = status.terminalCause;
    expect(cause).toMatchObject({ kind: 'cancelled' });
    if (cause?.kind !== 'cancelled') {
      throw new Error('expected a cancelled terminal cause');
    }
    expect(new Date(cause.requestedAt).toISOString()).toBe(cause.requestedAt);
    await broker.dispose();
    await output.close();
  });
});

if (process.platform === 'win32') {
  describe('managed command-file integration', () => {
    it('explains without admission, dispatches one raw command, and recovers a retained request', async () => {
      const { broker, backend, registry, output } = await harness();
      backend.caps = { ...backend.caps, rawCommandLine: true };
      const cwd = await mkdtemp(join(tmpdir(), 'cmd-broker-'));
      directories.push(cwd);
      await writeFile(join(cwd, 'forward.cmd'), '@echo off\r\n');
      registry.captureCwd = cwd;
      registry.captureEnv = { ComSpec: process.env['ComSpec']!, PATH: cwd };
      const spec = {
        kind: 'cmd-file' as const,
        path: 'forward',
        args: ['', '%PATH%', 'a b'],
        stdin: 'pipe' as const,
      };
      const explained = await broker.explain({ session: managedHandle, spec });
      expect(explained).toMatchObject({
        ok: true,
        value: {
          kind: 'cmd-file',
          argvParser: 'cmd-file',
          argv: [join(cwd, 'forward.cmd'), ...spec.args],
          profile: false,
          interactive: false,
        },
      });
      expect(registry.captures).toBe(0);
      expect(backend.allocations).toBe(0);
      const run = await broker.run({
        session: managedHandle,
        requestId,
        spec,
        waitMs: 50,
      });
      if (!run.ok) throw run.error;
      await waitUntil(() => backend.spawnInput !== null);
      const config = backend.spawnInput!.config;
      expect(config).toMatchObject({ argv: [], stdin: 'pipe', cwd });
      expect(config.commandLine).toContain('/d /e:on /v:off /s /c');
      expect(config.commandLine).toContain('%%cd:~,%PATH%%cd:~,%');
      await completeSuccess(backend, 'result');
      await waitUntil(() => broker.diagnostics().finalized === 1);
      backend.caps = { ...backend.caps, rawCommandLine: false };
      await rm(join(cwd, 'forward.cmd'));
      const replay = await broker.run({
        session: managedHandle,
        requestId,
        spec,
      });
      expect(replay).toMatchObject({
        ok: true,
        value: { operation: { operationId: run.value.operation.operationId } },
      });
      expect(backend.allocations).toBe(1);
      expect((await broker.dispose()).pending).toEqual([]);
      expect(backend.releaseCalls).toBe(1);
      await output.close();
    });

    it('refuses unsupported bundles before claims and malformed or missing targets before native allocation', async () => {
      const { broker, backend, registry, output } = await harness();
      const spec = { kind: 'cmd-file' as const, path: 'missing.cmd' };
      expect(
        await broker.run({ session: managedHandle, requestId, spec }),
      ).toMatchObject({ ok: false, error: { code: 'CAPABILITY_UNAVAILABLE' } });
      expect(registry.captures).toBe(0);
      expect(backend.allocations).toBe(0);
      backend.caps = { ...backend.caps, rawCommandLine: true };
      registry.captureEnv = {
        ComSpec: process.env['ComSpec']!,
        PATH: registry.captureCwd,
      };
      expect(
        await broker.run({
          session: managedHandle,
          requestId,
          spec,
          waitMs: 1000,
        }),
      ).toMatchObject({ ok: false, error: { code: 'PROGRAM_NOT_FOUND' } });
      expect(backend.allocations).toBe(0);
      expect((await broker.dispose()).pending).toEqual([]);
      await output.close();
    });
  });
} else {
  // SHL-02.unix: cmdFile is intentionally unsupported on non-Windows hosts.
  // That absence is a required execution, never a skipped test.
  describe('managed command-file integration (host without cmd support)', () => {
    it('refuses cmd-file on this host as intentionally unsupported', async () => {
      const { broker, backend, registry, output } = await harness();
      const spec = { kind: 'cmd-file' as const, path: 'forward.cmd' };
      expect(
        await broker.run({ session: managedHandle, requestId, spec }),
      ).toMatchObject({
        ok: false,
        error: { code: 'CAPABILITY_UNAVAILABLE' },
      });
      expect(registry.captures).toBe(0);
      expect(backend.allocations).toBe(0);
      expect((await broker.dispose()).pending).toEqual([]);
      await output.close();
    });
  });
}

describe('pipeline stage deadline ownership', () => {
  const spec = (
    stages: Array<{ program: string; deadlineMs?: number }>,
    deadlineMs = 5000,
  ): IoSpec => ({
    kind: 'pipeline',
    stages,
    deadlineMs,
    stdin: 'closed',
    completion: 'strict',
  });

  it('keeps fixed explicit caps while graph extension moves inherited bounds', async () => {
    const { broker, backend, output } = await harness();
    backend.caps = {
      ...backend.caps,
      pipeline: true,
      pipelineStageDeadlines: 1,
    };
    backend.extendDeadline = async (_claim, nativeDeadlineMs) => ({
      accepted: true,
      nativeDeadlineMs,
      effectiveDeadlineNativeMs: 2500,
      limitingStageIndices: [2],
    });
    try {
      const run = await broker.run({
        session: managedHandle,
        requestId,
        waitMs: 1000,
        spec: spec([
          { program: process.execPath },
          { program: process.execPath, deadlineMs: 5000 },
          { program: process.execPath, deadlineMs: 1500 },
        ]),
      });
      if (!run.ok) throw run.error;
      const graph = backend.pipelineInput!;
      expect(
        graph.config.stages.map((stage) => stage.deadlineNativeMs),
      ).toEqual([null, 6000, 2500]);
      expect(graph.deadlineNativeMs).toBe(6000);
      const before = statusOf(broker, run.value.operation.operationId);
      backend.advance(200);
      const extension = await broker.extendDeadline({
        session: managedHandle,
        operation: run.value.operation.operationId,
        totalMsFromAdmission: 10000,
      });
      expect(extension).toMatchObject({
        ok: true,
        value: {
          accepted: true,
          limitingStageIndices: [2],
          effectiveDeadlineAt: before.stages[2].deadlineAt,
        },
      });
      const after = statusOf(broker, run.value.operation.operationId);
      expect(
        Date.parse(after.stages[0].deadlineAt!) -
          Date.parse(before.stages[0].deadlineAt!),
      ).toBe(5000);
      expect(after.stages.slice(1).map((stage) => stage.deadlineAt)).toEqual(
        before.stages.slice(1).map((stage) => stage.deadlineAt),
      );
      expect(
        graph.config.stages.map((stage) => stage.deadlineNativeMs),
      ).toEqual([null, 6000, 2500]);
      expect(
        await broker.extendDeadline({
          session: managedHandle,
          operation: run.value.operation.operationId,
          totalMsFromAdmission: 10000,
        }),
      ).toMatchObject({
        ok: false,
        error: { code: 'DEADLINE_EXTENSION_REFUSED' },
      });
    } finally {
      await broker.dispose();
      await output.close();
    }
  });

  it('publishes tied unlaunched timeouts before the refused spawn can latch failure', async () => {
    const { broker, backend, output } = await harness();
    backend.caps = {
      ...backend.caps,
      pipeline: true,
      pipelineStageDeadlines: 1,
    };
    backend.spawnPipeline = async (graph) => {
      backend.pipelineInput = graph;
      for (const stage of graph.config.stages)
        graph.onStageLaunch?.({
          stageIndex: stage.index,
          state: stage.index === 0 ? 'launched' : 'not-launched',
          error: null,
        });
      graph.onDeadline({
        source: 'stage',
        stageIndices: [1, 2],
        deadlineNativeMs: 1100,
        atNativeMs: 1300,
      });
      graph.onStageExit({
        stageIndex: 0,
        exitCode: 0,
        signal: null,
        atNativeMs: 1301,
        certainty: 'proved',
        terminated: true,
        timedOut: false,
      });
      throw {
        code: 'DEADLINE_EXPIRED',
        phase: 'launch',
        message: 'original cap elapsed',
        retryable: false,
        certainty: 'proved',
      };
    };
    try {
      const run = await broker.run({
        session: managedHandle,
        requestId,
        waitMs: 1000,
        spec: spec([
          { program: process.execPath },
          { program: process.execPath, deadlineMs: 100 },
          { program: process.execPath, deadlineMs: 100 },
        ]),
      });
      if (!run.ok) throw run.error;
      await waitUntil(() => backend.pipelineInput !== null);
      const status = statusOf(broker, run.value.operation.operationId);
      expect(status.terminalCause).toEqual({
        kind: 'deadline',
        source: 'stage',
        stageIndices: [1, 2],
      });
      expect(status.stages.map((stage) => stage.terminal)).toEqual([
        'failed',
        'timed_out',
        'timed_out',
      ]);
      expect(status.stages.map((stage) => stage.exitCode)).toEqual([
        0,
        null,
        null,
      ]);
      expect(
        status.stages
          .slice(1)
          .every(
            (stage) =>
              stage.launch === 'not-launched' && stage.state === 'draining',
          ),
      ).toBe(true);
    } finally {
      await broker.dispose();
      await output.close();
    }
  });

  it.each(['lease', 'allocation'] as const)(
    'observes a stage cap during held %s and retains late ownership',
    async (phase) => {
      const { broker, backend, registry, output } = await harness();
      backend.caps = {
        ...backend.caps,
        pipeline: true,
        pipelineStageDeadlines: 1,
      };
      let release!: () => void;
      let entered = phase === 'lease';
      const gate = new Promise<void>((resolve) => {
        release = resolve;
      });
      if (phase === 'lease') registry.acquireGate = gate;
      else {
        const allocate = backend.allocatePipelineStreams.bind(backend);
        backend.allocatePipelineStreams = async (...args) => {
          entered = true;
          await gate;
          return allocate(...args);
        };
      }
      try {
        const run = await broker.run({
          session: managedHandle,
          requestId,
          waitMs: 1,
          spec: spec([
            { program: process.execPath, deadlineMs: 40 },
            { program: process.execPath },
          ]),
        });
        if (!run.ok) throw run.error;
        await waitUntil(() => entered);
        backend.advance(100);
        await waitUntil(
          () =>
            statusOf(broker, run.value.operation.operationId).terminal ===
            'timed_out',
        );
        // Keep the real preparation boundary held through an advance and an
        // explicit bootstrap reconciliation, not only the terminal callback.
        await new Promise((resolve) => setTimeout(resolve, 100));
        await broker.reconcileBootstrap();
        expect(broker.diagnostics().finalized).toBe(0);
        expect(statusOf(broker, run.value.operation.operationId)).toMatchObject(
          {
            terminalCause: {
              kind: 'deadline',
              source: 'stage',
              stageIndices: [0],
            },
            cleanupComplete: false,
          },
        );
        expect(backend.pipelineInput).toBeNull();
        expect(backend.releaseCalls).toBe(0);
        release();
        await waitUntil(() => broker.diagnostics().finalized === 1);
        expect(backend.pipelineInput).toBeNull();
        expect(registry.last()).toMatchObject({ dispatched: false });
        expect(backend.releaseCalls).toBe(phase === 'allocation' ? 1 : 0);
        expect(
          statusOf(broker, run.value.operation.operationId).stages[0],
        ).toMatchObject({
          launch: 'not-launched',
          terminal: 'timed_out',
          exitCode: null,
          signal: null,
        });
      } finally {
        release();
        await broker.dispose();
        await output.close();
      }
    },
  );

  it('refuses an explicit equal cap on a legacy worker before ownership', async () => {
    const { broker, backend, registry, output } = await harness();
    backend.caps = { ...backend.caps, pipeline: true };
    try {
      expect(
        await broker.run({
          session: managedHandle,
          requestId,
          spec: spec([{ program: process.execPath, deadlineMs: 5000 }]),
        }),
      ).toMatchObject({ ok: false, error: { code: 'CAPABILITY_UNAVAILABLE' } });
      expect(registry.captures).toBe(0);
      expect(backend.allocations).toBe(0);
    } finally {
      await broker.dispose();
      await output.close();
    }
  });
});

describe('launch continuation deadline checks', () => {
  it('keeps a whole-millisecond deadline behind a fractional admission instant', async () => {
    const { broker, backend, output } = await harness();
    const admittedAt = 10_000.75;
    const budgetMs = 1_200;
    let exactNow = admittedAt;
    const clock = {
      capability: { kind: 'monotonic' as const, suspendAware: true },
      nowMs: () => Math.floor(exactNow),
      deadlineAnchorMs: () => Math.ceil(exactNow),
    };
    backend.clock = () => clock;

    try {
      const run = await broker.run({
        session: managedHandle,
        requestId,
        spec: spawnSpec({ deadlineMs: budgetMs }),
        waitMs: 0,
      });
      if (!run.ok) throw run.error;
      const operation = run.value.operation.operationId;
      await waitUntil(() => backend.spawnInput !== null);
      const input = backend.spawnInput!;
      const pollDeadline = () => {
        if (clock.nowMs() >= input.deadlineNativeMs)
          input.onDeadline?.(clock.nowMs());
      };

      // The published clock has reached the old wire deadline, but less than
      // the requested budget has elapsed since admission.
      exactNow = admittedAt + budgetMs - 0.25;
      pollDeadline();
      expect(statusOf(broker, operation).terminal).toBeNull();

      exactNow = Math.ceil(admittedAt + budgetMs);
      pollDeadline();
      expect(statusOf(broker, operation)).toMatchObject({
        terminal: 'timed_out',
        terminalCause: { kind: 'deadline' },
      });
    } finally {
      const input = backend.spawnInput;
      if (input !== null) {
        input.onProducerEnd('stdout', { kind: 'eof', finalOffset: 0 });
        input.onProducerEnd('stderr', { kind: 'eof', finalOffset: 0 });
        input.onExit({
          exitCode: 0,
          signal: null,
          atNativeMs: clock.nowMs(),
          certainty: 'proved',
        });
      }
      await broker.dispose();
      await output.close();
    }
  });

  it('keeps an observation timeout distinct from the operation deadline', async () => {
    const { broker, backend, output } = await harness();
    let open!: () => void;
    let entered = false;
    const gate = new Promise<void>((resolve) => {
      open = resolve;
    });
    backend.allocateStreams = async () => {
      entered = true;
      await gate;
      throw {
        code: 'DEADLINE_EXPIRED',
        phase: 'launch',
        message: 'observation expired',
        retryable: true,
        certainty: 'uncertain',
      };
    };
    const run = await broker.run({
      session: managedHandle,
      requestId,
      spec: spawnSpec(),
      waitMs: 1,
    });
    if (!run.ok) throw run.error;
    await waitUntil(() => entered);
    open();
    await waitUntil(() => broker.diagnostics().finalized === 1);
    expect(statusOf(broker, run.value.operation.operationId)).toMatchObject({
      terminal: 'failed',
      terminalCause: {
        kind: 'launch-failure',
        error: { code: 'DEADLINE_EXPIRED' },
      },
    });
    expect((await broker.dispose()).pending).toEqual([]);
    await output.close();
  });
  it.each(['allocation', 'admission', 'dispatch'] as const)(
    'stops after a held %s without launching and releases the exact owner',
    async (phase) => {
      const { broker, backend, registry, output } = await harness();
      let open!: () => void;
      let entered = false;
      const gate = new Promise<void>((resolve) => {
        open = resolve;
      });
      if (phase === 'allocation') {
        const allocate = backend.allocateStreams.bind(backend);
        backend.allocateStreams = async (claim, config) => {
          entered = true;
          await gate;
          return allocate(claim, config);
        };
      } else {
        const acquire = registry.acquireManagedOperation.bind(registry);
        registry.acquireManagedOperation = async (...args) => {
          const lease = await acquire(...args);
          if (lease.ok) {
            if (phase === 'admission') {
              const admit = lease.result.admit.bind(lease.result);
              lease.result.admit = async (candidate) => {
                entered = true;
                await gate;
                return admit(candidate);
              };
            } else {
              const dispatch = lease.result.dispatch.bind(lease.result);
              lease.result.dispatch = async (lookup) => {
                entered = true;
                await gate;
                return dispatch(lookup);
              };
            }
          }
          return lease;
        };
      }
      const run = await broker.run({
        session: managedHandle,
        requestId,
        spec: spawnSpec({ deadlineMs: 100 }),
        waitMs: 1,
      });
      if (!run.ok) throw run.error;
      await waitUntil(() => entered);
      backend.advance(200);
      open();
      await waitUntil(() => broker.diagnostics().finalized === 1);
      expect(statusOf(broker, run.value.operation.operationId)).toMatchObject({
        terminal: 'timed_out',
        terminalCause: { kind: 'deadline' },
        cleanupComplete: true,
      });
      expect(backend.spawnInput).toBeNull();
      expect(backend.releaseCalls).toBe(1);
      expect((await broker.dispose()).pending).toEqual([]);
      expect(backend.releaseCalls).toBe(1);
      await output.close();
    },
  );
});

describe('managed shell ownership integration', () => {
  const spec = {
    kind: 'shell' as const,
    engine: 'pwsh' as const,
    mode: 'script' as const,
    script: 'Write-Output "fixture"',
    stdin: 'pipe' as const,
  };
  it('retains a cancelled pre-admission claim until its native release is proved', async () => {
    const { broker, backend, admission, scripts, output } = await harness({
      shell: true,
    });
    let open!: () => void;
    let began = false;
    const gate = new Promise<void>((resolve) => {
      open = resolve;
    });
    const allocate = backend.allocateStreams.bind(backend);
    backend.allocateStreams = async (claim, config) => {
      began = true;
      await gate;
      return allocate(claim, config);
    };
    backend.releaseFacts = {
      scope: 'job',
      complete: false,
      certainty: 'uncertain',
      pending: ['allocation'],
    };
    const run = await broker.run({
      session: managedHandle,
      requestId,
      spec,
      waitMs: 1,
    });
    if (!run.ok) throw run.error;
    await waitUntil(() => began);
    await broker.cancel({
      session: managedHandle,
      operation: run.value.operation.operationId,
    });
    open();
    await waitUntil(
      () => statusOf(broker, run.value.operation.operationId).terminal !== null,
    );
    expect(statusOf(broker, run.value.operation.operationId)).toMatchObject({
      terminal: 'cancelled',
      cleanupComplete: false,
    });
    expect(broker.diagnostics()).toMatchObject({
      finalized: 0,
      pendingBootstrap: 1,
    });
    expect(admission.records.size).toBe(0);
    expect(backend.spawnInput).toBeNull();
    backend.releaseFacts = {
      scope: 'job',
      complete: true,
      certainty: 'proved',
      pending: [],
    };
    await waitUntil(() => broker.diagnostics().finalized === 1);
    expect(
      statusOf(broker, run.value.operation.operationId).cleanupComplete,
    ).toBe(true);
    expect(broker.diagnostics().pendingBootstrap).toBe(0);
    expect(scripts.pending()).toHaveLength(0);
    expect((await broker.dispose()).pending).toEqual([]);
    await output.close();
  });
  it('explains without reserving storage, then admits a separate script and releases it after native cleanup', async () => {
    const { broker, backend, admission, scripts, quota, output } =
      await harness({ shell: true });
    const explained = await broker.explain({ session: managedHandle, spec });
    expect(explained).toMatchObject({
      ok: true,
      value: {
        kind: 'shell',
        engine: 'pwsh',
        engineVersion: 'fixture-1',
        decoder: 'utf-8',
        stdin: 'pipe',
      },
    });
    expect(scripts.pending()).toHaveLength(0);
    expect(quota.used()).toBe(0);
    const run = await broker.run({
      session: managedHandle,
      requestId,
      spec,
      waitMs: 50,
    });
    if (!run.ok) throw run.error;
    await waitUntil(() => backend.spawnInput !== null);
    expect(
      statusOf(broker, run.value.operation.operationId).resolved,
    ).toMatchObject({ engineVersion: 'fixture-1', decoder: 'utf-8' });
    const source = backend.spawnInput!.config.argv.at(-1)!;
    expect(await readFile(source, 'utf8')).toBe(spec.script);
    expect(backend.spawnInput!.config.stdin).toBe('pipe');
    expect(admission.records.get(requestId)?.phase).toBe('started');
    expect(scripts.pending()).toHaveLength(1);
    expect(quota.used()).toBeGreaterThan(Buffer.byteLength(spec.script));
    const replay = await broker.run({
      session: managedHandle,
      requestId,
      spec,
    });
    expect(replay).toMatchObject({
      ok: true,
      value: { operation: { operationId: run.value.operation.operationId } },
    });
    expect(backend.allocations).toBe(1);
    await completeSuccess(backend, 'ok');
    await waitUntil(() => broker.diagnostics().finalized === 1);
    await expect(stat(source)).rejects.toMatchObject({ code: 'ENOENT' });
    expect(scripts.pending()).toHaveLength(0);
    expect(quota.used()).toBe(0);
    await broker.dispose();
    await output.close();
  });
  it('retains the script and its quota when the process has exited but cleanup is unproved', async () => {
    const { broker, backend, scripts, quota, output } = await harness({
      shell: true,
    });
    const run = await broker.run({
      session: managedHandle,
      requestId,
      spec,
      waitMs: 50,
    });
    if (!run.ok) throw run.error;
    await waitUntil(() => backend.spawnInput !== null);
    const source = backend.spawnInput!.config.argv.at(-1)!;
    const held: CleanupFacts = {
      scope: 'job',
      complete: false,
      certainty: 'uncertain',
      pending: ['descendant'],
    };
    backend.cleanupFacts = held;
    backend.releaseFacts = held;
    await completeSuccess(backend, 'ok');
    await new Promise((resolve) => setTimeout(resolve, 40));
    expect(await readFile(source, 'utf8')).toBe(spec.script);
    expect(scripts.pending()).toHaveLength(1);
    expect(quota.used()).toBeGreaterThan(0);
    expect(broker.diagnostics().finalized).toBe(0);
    backend.cleanupFacts = {
      scope: 'job',
      complete: true,
      certainty: 'proved',
      pending: [],
    };
    backend.releaseFacts = backend.cleanupFacts;
    backend.spawnInput!.onCleanup(backend.cleanupFacts);
    await waitUntil(() => broker.diagnostics().finalized === 1);
    expect(scripts.pending()).toHaveLength(0);
    await expect(stat(source)).rejects.toMatchObject({ code: 'ENOENT' });
    await broker.dispose();
    await output.close();
  });
  it('cancels a held storage preparation without launching or forgetting the late directory', async () => {
    const { broker, backend, scripts, quota, output } = await harness({
      shell: true,
    });
    let open!: () => void;
    const gate = new Promise<void>((resolve) => {
      open = resolve;
    });
    let started = false;
    const reserve = scripts.reserve.bind(scripts);
    scripts.reserve = (input) => {
      const result = reserve(input);
      if (!result.ok) return result;
      const lease = result.value;
      return {
        ok: true,
        value: {
          directory: lease.directory,
          rollbackUnsubmitted: () => lease.rollbackUnsubmitted(),
          cleanup: (proof) => lease.cleanup(proof),
          prepare: async () => {
            started = true;
            await gate;
            return lease.prepare();
          },
        },
      };
    };
    const run = await broker.run({
      session: managedHandle,
      requestId,
      spec,
      waitMs: 1,
    });
    if (!run.ok) throw run.error;
    await waitUntil(() => started);
    await broker.cancel({
      session: managedHandle,
      operation: run.value.operation.operationId,
    });
    expect(backend.spawnInput).toBeNull();
    expect(scripts.pending()).toHaveLength(1);
    open();
    await waitUntil(() => broker.diagnostics().finalized === 1);
    expect(backend.spawnInput).toBeNull();
    expect(scripts.pending()).toHaveLength(0);
    expect(quota.used()).toBe(0);
    await broker.dispose();
    await output.close();
  });
});

describe('definite admission rejection and native release ownership', () => {
  it('opens one stdout tee in the captured cwd while retaining stderr separately', async () => {
    const { broker, backend, output } = await harness();
    const cwd = await mkdtemp(join(tmpdir(), 'broker-tee-'));
    directories.push(cwd);
    const run = await broker.run({
      session: managedHandle,
      requestId,
      spec: spawnSpec({
        cwd,
        output: {
          capture: 'preview',
          tee: [{ sink: 'file', path: 'output.txt' }],
        },
      }),
      waitMs: 50,
    });
    if (!run.ok) throw run.error;
    await waitUntil(() => backend.spawnInput !== null);
    const input = backend.spawnInput!;
    for (const [direction, text] of [
      ['stdout', 'payload'],
      ['stderr', 'diagnostic'],
    ] as const) {
      const written = await input.onOutput(direction, {
        offset: 0,
        bytes: Buffer.from(text),
        observation: null,
      });
      expect(written.error).toBeNull();
      input.onProducerEnd(direction, {
        kind: 'eof',
        finalOffset: Buffer.byteLength(text),
      });
    }
    input.onExit({
      exitCode: 0,
      signal: null,
      atNativeMs: 2000,
      certainty: 'proved',
    });
    await waitUntil(() => broker.diagnostics().finalized === 1);
    expect(await readFile(join(cwd, 'output.txt'), 'utf8')).toBe('payload');
    expect(
      statusOf(broker, run.value.operation.operationId).streams.find(
        (item) => item.stream.kind === 'process-stderr',
      )?.counters.accepted,
    ).toBe(10);
    expect((await broker.dispose()).pending).toEqual([]);
    await output.close();
  });

  it('publishes a delayed rejection and retires local ownership without rolling back submission', async () => {
    const { broker, registry, backend, admission, output, scripts, quota } =
      await harness({ shell: true, admitMode: 'rejected' });
    let proceed!: () => void;
    registry.admitGate = new Promise<void>((resolve) => {
      proceed = resolve;
    });
    const spec = {
      kind: 'shell' as const,
      engine: 'pwsh' as const,
      mode: 'script' as const,
      script: 'Write-Output fixture',
    };
    const run = await broker.run({
      session: managedHandle,
      requestId,
      spec,
      waitMs: 1,
    });
    if (!run.ok) throw run.error;
    await waitUntil(() => registry.last() !== undefined);
    proceed();
    await waitUntil(() => broker.diagnostics().finalized === 1);
    expect(statusOf(broker, run.value.operation.operationId)).toMatchObject({
      terminal: 'failed',
      cleanupComplete: true,
      nativeError: { code: 'CAPACITY_EXCEEDED' },
    });
    expect(registry.last()!.rolledBack).toBe(false);
    expect(registry.last()!.released).toBe(true);
    expect(admission.records.size).toBe(0);
    expect(admission.transitionCalls).toBe(0);
    expect(backend.spawnInput).toBeNull();
    expect(backend.releaseCalls).toBe(1);
    expect(scripts.pending()).toHaveLength(0);
    expect(quota.used()).toBe(0);
    expect(broker.diagnostics().pendingBootstrap).toBe(0);
    expect((await broker.dispose()).pending).toEqual([]);
    expect(backend.releaseCalls).toBe(1);
    await output.close();
  });
  it('does not re-release a proved claim during output retries or disposal', async () => {
    const { broker, backend, output } = await harness({
      wrapStore: (store) =>
        scriptedCloseStore(store, [
          { complete: false, pending: [] },
          { complete: false, pending: [] },
        ]).store,
    });
    backend.releaseSequence = [
      { scope: 'job', complete: true, certainty: 'proved', pending: [] },
    ];
    backend.releaseFacts = {
      scope: 'job',
      complete: false,
      certainty: 'uncertain',
      pending: ['unknown-claim'],
    };
    const run = await broker.run({
      session: managedHandle,
      requestId,
      spec: spawnSpec(),
      waitMs: 50,
    });
    if (!run.ok) throw run.error;
    await completeSuccess(backend, 'finished');
    await waitUntil(() => broker.diagnostics().finalized === 1);
    backend.spawnInput!.onCleanup({
      scope: 'job',
      complete: false,
      certainty: 'uncertain',
      pending: ['late-retired-observation'],
    });
    expect(backend.releaseCalls).toBe(1);
    expect(
      statusOf(broker, run.value.operation.operationId).cleanupComplete,
    ).toBe(true);
    expect((await broker.dispose()).pending).toEqual([]);
    expect(backend.releaseCalls).toBe(1);
    await output.close();
  });
  it('joins a held native release when disposal overlaps resolution', async () => {
    const { broker, backend, output } = await harness();
    let proceed!: () => void;
    const gate = new Promise<void>((resolve) => {
      proceed = resolve;
    });
    backend.release = async () => {
      backend.releaseCalls++;
      await gate;
      return { scope: 'job', complete: true, certainty: 'proved', pending: [] };
    };
    const run = await broker.run({
      session: managedHandle,
      requestId,
      spec: spawnSpec(),
      waitMs: 50,
    });
    if (!run.ok) throw run.error;
    await completeSuccess(backend, 'finished');
    await waitUntil(() => backend.releaseCalls === 1);
    const disposal = broker.dispose();
    await new Promise((resolve) => setTimeout(resolve, 25));
    expect(backend.releaseCalls).toBe(1);
    proceed();
    expect((await disposal).pending).toEqual([]);
    expect(backend.releaseCalls).toBe(1);
    await output.close();
  });
});

describe('I44 caller precedence', () => {
  it('rejects absent and unknown kinds before retained conflict and closing', async () => {
    const { broker, backend, output } = await retainedSuccess();
    const specs = [{}, { kind: 'unrecognized-operation' }];
    const codes: string[] = [];
    for (const spec of specs) {
      const result = await broker.run({
        session: managedHandle,
        requestId,
        spec,
      } as never);
      codes.push(result.ok ? 'unexpected-success' : result.error.code);
    }
    await broker.dispose();
    for (const spec of specs) {
      const result = await broker.run({
        session: managedHandle,
        requestId,
        spec,
      } as never);
      codes.push(result.ok ? 'unexpected-success' : result.error.code);
    }
    expect(codes).toEqual(Array(4).fill('ARGUMENT_INVALID'));
    expect(backend.allocations).toBe(1);
    await output.close();
  });

  it('rejects a malformed nested copy StreamRef before closing', async () => {
    const { broker, backend, output } = await harness();
    const disposal = broker.dispose();
    const result = await broker.run({
      session: managedHandle,
      requestId,
      spec: { kind: 'copy', source: { stream: {} }, sink: { path: 'out.bin' } },
    } as never);
    expect(result).toMatchObject({
      ok: false,
      error: { code: 'ARGUMENT_INVALID' },
    });
    expect(backend.allocations).toBe(0);
    await disposal;
    await output.close();
  });

  it('rejects a mixed copy path discriminator before the real copy broker can dereference it', async () => {
    const copy = new CopyOperationBrokerImpl({
      registry: {
        validateManagedHandle: () => ({ ok: true, result: descriptor() }),
      },
      admission: { lookup: async () => null },
      files: null,
      identity: null,
      endpoints: null,
    } as never);
    const { broker, backend, output } = await harness({ copy });
    const stream: StreamRef = {
      owner,
      workerIncarnation: 'worker',
      operationId: null,
      endpointId: 'endpoint',
      streamNumber: 1,
      kind: 'file-source',
      direction: 'out',
      media: 'bytes',
      halfClose: 'unsupported',
      finalOffset: null,
    };
    await expect(
      broker.run({
        session: managedHandle,
        requestId,
        spec: {
          kind: 'copy',
          source: { path: null, stream },
          sink: { path: 'out.bin' },
        },
      } as never),
    ).resolves.toMatchObject({
      ok: false,
      error: { code: 'ARGUMENT_INVALID' },
    });
    expect(backend.allocations).toBe(0);
    await broker.dispose();
    await output.close();
  });

  it.each([
    [
      'graph',
      {
        kind: 'pipeline',
        stages: [{ program: process.execPath }],
        stdin: 'closed',
        completion: 'strict',
        parallel: true,
      },
    ],
    [
      'stage',
      {
        kind: 'pipeline',
        stages: [{ program: process.execPath, shell: true }],
        stdin: 'closed',
        completion: 'strict',
      },
    ],
    [
      'stage-output',
      {
        kind: 'pipeline',
        stages: [
          { program: process.execPath, output: { captureStdout: 'preview' } },
        ],
        stdin: 'closed',
        completion: 'strict',
      },
    ],
    [
      'stage-tee',
      {
        kind: 'pipeline',
        stages: [
          {
            program: process.execPath,
            output: {
              teeStderr: [{ sink: 'file', path: 'out.log', lossy: true }],
            },
          },
        ],
        stdin: 'closed',
        completion: 'strict',
      },
    ],
  ])(
    'rejects illegal pipeline %s keys before closing',
    async (_scope, spec) => {
      const { broker, backend, output } = await harness();
      const disposal = broker.dispose();
      const result = await broker.run({
        session: managedHandle,
        requestId,
        spec,
      } as never);
      expect(result).toMatchObject({
        ok: false,
        error: { code: 'ARGUMENT_INVALID' },
      });
      expect(backend.allocations).toBe(0);
      await disposal;
      await output.close();
    },
  );

  const foreignHandle = descriptorHandle({
    hostId: 'other-host',
    brokerInstance: owner.brokerInstance,
    sessionId: owner.sessionId,
    generation: owner.generation,
  });
  const unknownHandle = descriptorHandle({
    hostId: owner.hostId,
    brokerInstance: owner.brokerInstance,
    sessionId: 's-11111111-1111-1111-1111-111111111111',
    generation: owner.generation,
  });
  const nextGenerationHandle = descriptorHandle({
    hostId: owner.hostId,
    brokerInstance: owner.brokerInstance,
    sessionId: owner.sessionId,
    generation: owner.generation + 1,
  });

  async function retainedSuccess() {
    const seeded = await harness();
    const first = await seeded.broker.run({
      session: managedHandle,
      requestId,
      spec: spawnSpec(),
      waitMs: 30,
    });
    if (!first.ok) throw first.error;
    await completeSuccess(seeded.backend, 'retained');
    await waitUntil(
      () =>
        statusOf(seeded.broker, first.value.operation.operationId).terminal !==
        null,
    );
    return { ...seeded, first };
  }

  it('refuses a stale generation before retained success or a changed-spec conflict', async () => {
    const { broker, registry, backend, output } = await retainedSuccess();
    registry.generation = owner.generation + 1;

    const identical = await broker.run({
      session: managedHandle,
      requestId,
      spec: spawnSpec(),
      waitMs: 30,
    });
    expect(identical.ok).toBe(false);
    if (!identical.ok)
      expect(identical.error.code).toBe('SESSION_GENERATION_STALE');

    const changed = await broker.run({
      session: managedHandle,
      requestId,
      spec: spawnSpec({ args: ['--different'] }),
      waitMs: 30,
    });
    expect(changed.ok).toBe(false);
    if (!changed.ok)
      expect(changed.error.code).toBe('SESSION_GENERATION_STALE');

    // A current handle with the old request ID is a different owner, never a
    // silent rebind.
    const rebound = await broker.run({
      session: nextGenerationHandle,
      requestId,
      spec: spawnSpec(),
      waitMs: 30,
    });
    expect(rebound.ok).toBe(false);
    if (!rebound.ok) expect(rebound.error.code).toBe('REQUEST_CONFLICT');
    expect(backend.allocations).toBe(1);
    await output.close();
  });

  it('classifies a foreign, unknown or malformed handle before any retained conflict', async () => {
    const { broker, backend, output } = await retainedSuccess();

    const foreign = await broker.run({
      session: foreignHandle,
      requestId,
      spec: spawnSpec(),
      waitMs: 30,
    });
    expect(foreign.ok).toBe(false);
    if (!foreign.ok) expect(foreign.error.code).toBe('SESSION_WRONG_BROKER');

    const unknown = await broker.run({
      session: unknownHandle,
      requestId,
      spec: spawnSpec(),
      waitMs: 30,
    });
    expect(unknown.ok).toBe(false);
    if (!unknown.ok) expect(unknown.error.code).toBe('SESSION_UNKNOWN');

    const malformed = await broker.run({
      session: 'not-a-bounded-handle',
      requestId,
      spec: spawnSpec(),
      waitMs: 30,
    });
    expect(malformed.ok).toBe(false);
    if (!malformed.ok) expect(malformed.error.code).toBe('ARGUMENT_INVALID');

    expect(backend.allocations).toBe(1);
    await output.close();
  });

  it('lets a nested structural error beat the closing latch, without an effect', async () => {
    const { broker, backend, output } = await harness();
    const disposal = broker.dispose();

    const malformed = await broker.run({
      session: managedHandle,
      requestId,
      spec: spawnSpec({ program: `bad\0program` }),
      waitMs: 30,
    });
    expect(malformed.ok).toBe(false);
    if (!malformed.ok) expect(malformed.error.code).toBe('ARGUMENT_NUL');

    const valid = await broker.run({
      session: managedHandle,
      requestId,
      spec: spawnSpec(),
      waitMs: 30,
    });
    expect(valid.ok).toBe(false);
    if (!valid.ok) expect(valid.error.code).toBe('OPERATION_TERMINAL');

    expect(backend.allocations).toBe(0);
    await disposal;
    await output.close();
  });

  it('applies the same structural and closing precedence to the public copy wrapper', async () => {
    const copyCalls: unknown[] = [];
    const copy = {
      run: async (request: unknown) => {
        copyCalls.push(request);
        return {
          ok: false as const,
          error: {
            code: 'INTERNAL' as const,
            phase: 'launch' as const,
            message: 'copy fake',
            retryable: false,
            certainty: 'proved' as const,
          },
        };
      },
      dispose: async () => ({ pending: [] as string[] }),
    } as unknown as CopyOperationBroker;
    const { broker, output } = await harness({ copy });
    const disposal = broker.dispose();

    const malformed = await broker.run({
      session: managedHandle,
      requestId,
      spec: {
        kind: 'copy',
        source: { path: 'in.bin', stream: {} },
        sink: { path: 'out.bin' },
      },
      waitMs: 30,
    } as never);
    expect(malformed.ok).toBe(false);
    if (!malformed.ok) expect(malformed.error.code).toBe('ARGUMENT_INVALID');

    const valid = await broker.run({
      session: managedHandle,
      requestId,
      spec: {
        kind: 'copy',
        source: { path: 'in.bin' },
        sink: { path: 'out.bin' },
      },
      waitMs: 30,
    });
    expect(valid.ok).toBe(false);
    if (!valid.ok) expect(valid.error.code).toBe('OPERATION_TERMINAL');
    expect(copyCalls).toHaveLength(0);

    await disposal;
    await output.close();
  });

  it('keeps identical retained observation after cell completion, close and expiry without effects', async () => {
    const { broker, registry, backend, output } = await retainedSuccess();
    const count = backend.allocations;

    registry.state = 'closed';
    const closed = await broker.run({
      session: managedHandle,
      requestId,
      spec: spawnSpec(),
      waitMs: 30,
    });
    expect(closed.ok).toBe(true);

    registry.state = 'expired';
    const expired = await broker.run({
      session: managedHandle,
      requestId,
      spec: spawnSpec(),
      waitMs: 30,
    });
    expect(expired.ok).toBe(true);
    expect(backend.allocations).toBe(count);
    await output.close();
  });
});

describe('drain subject source hooks', () => {
  const authority = (decisionVersion = 1, drainId = 'drain-1') => ({
    identity: {
      installationId: 'installation',
      brokerInstance: owner.brokerInstance,
      epoch: 'epoch-1',
      drainId,
      requestId: `r1.1700000000100.${'d'.repeat(32)}`,
    },
    decisionVersion,
  });
  const observedUntil = async (
    source: ReturnType<ManagedOperationBroker['drainSource']>,
    target: Parameters<typeof source.observeCaptured>[0],
    predicate: (value: ReturnType<typeof source.observeCaptured>) => boolean,
  ) => {
    let current = source.observeCaptured(target);
    await waitUntil(() => {
      current = source.observeCaptured(target);
      return predicate(current);
    });
    return current;
  };

  it('captures a held provisional managed target and cancels it by exact identity', async () => {
    const { broker, registry, backend, output } = await harness();
    let release!: () => void;
    registry.admitGate = new Promise<void>((resolve) => {
      release = resolve;
    });
    const run = await broker.run({
      session: managedHandle,
      requestId,
      spec: spawnSpec(),
      waitMs: 0,
    });
    if (!run.ok) throw run.error;
    const source = broker.drainSource();
    const captured = source.capture();
    expect(captured).toHaveLength(1);
    const target = captured[0]!;
    expect(target).toMatchObject({
      producer: 'managed',
      kind: 'spawn',
      operationId: run.value.operation.operationId,
      requestId,
      owner: { sessionId: owner.sessionId, generation: owner.generation },
      workerIncarnation: null,
    });
    expect(source.observeCaptured(target)).toMatchObject({
      kind: 'observed',
      lifecycleResolved: false,
      terminal: null,
      cleanup: { complete: false },
    });

    const foreign = {
      ...target,
      requestId: `r1.1700000000101.${'e'.repeat(32)}`,
    };
    expect(source.observeCaptured(foreign)).toMatchObject({
      kind: 'unavailable',
      reason: 'identity-mismatch',
    });
    expect(await source.cancelCaptured(foreign, authority())).toMatchObject({
      kind: 'unavailable',
      error: { code: 'OPERATION_NOT_OWNED', phase: 'drain' },
    });
    expect(backend.cancelRequested).toBe(false);

    expect(await source.cancelCaptured(target, authority())).toEqual({
      kind: 'requested',
    });
    expect(await source.cancelCaptured(target, authority())).toEqual({
      kind: 'already-requested',
    });
    expect(
      await source.cancelCaptured(target, authority(2, 'other-drain')),
    ).toMatchObject({
      kind: 'unavailable',
      error: { code: 'DRAIN_EPOCH_STALE' },
    });
    expect(source.capture()).toHaveLength(1);

    release();
    await observedUntil(
      source,
      target,
      (value) => value.kind === 'observed' && value.terminal !== null,
    );
    // The cancelled provisional target never became fresh launched work.
    expect(backend.spawnInput).toBeNull();
    const settled = await broker.dispose();
    expect(settled.pending).toEqual([]);
    await output.close();
  });

  it('hands a provisional capture to the launched entry and cancels an old generation', async () => {
    const { broker, registry, backend, output } = await harness();
    let releaseAcquire!: () => void;
    registry.acquireGate = new Promise<void>((resolve) => {
      releaseAcquire = resolve;
    });
    const run = await broker.run({
      session: managedHandle,
      requestId,
      spec: spawnSpec(),
      waitMs: 0,
    });
    if (!run.ok) throw run.error;
    const source = broker.drainSource();
    const target = source
      .capture()
      .find(
        (candidate) =>
          candidate.operationId === run.value.operation.operationId,
      );
    expect(target).toBeDefined();
    expect(target).toMatchObject({ workerIncarnation: null });
    releaseAcquire();
    await waitUntil(() => backend.spawnInput !== null);
    // The same entry gained its launch incarnation; the null capture handoff
    // still identifies it without a fresh lookup, while the observation keeps
    // the exact frozen target the controller indexes.
    const launched = source.observeCaptured(target!);
    expect(launched).toMatchObject({
      kind: 'observed',
      lifecycleResolved: false,
      target,
    });
    if (launched.kind === 'observed') {
      expect(launched.target.workerIncarnation).toBeNull();
      expect(JSON.stringify(launched.target)).toBe(JSON.stringify(target));
    }
    // The session moved on; capture and cancellation never consult it.
    registry.generation = owner.generation + 1;
    expect(
      source
        .capture()
        .some((candidate) => candidate.operationId === target!.operationId),
    ).toBe(true);
    expect(await source.cancelCaptured(target!, authority())).toEqual({
      kind: 'requested',
    });
    expect(backend.cancelRequested).toBe(true);
    const terminalObservation = await observedUntil(
      source,
      target!,
      (value) => value.kind === 'observed' && value.terminal !== null,
    );
    expect(terminalObservation).toMatchObject({ kind: 'observed', target });
    // A terminal target that is still settling reports already-resolved
    // without claiming cleanup; repeat calls stay stable.
    expect(await source.cancelCaptured(target!, authority())).toEqual({
      kind: 'already-resolved',
    });
    const settled = await broker.dispose();
    expect(settled.pending).toEqual([]);
    await output.close();
  });

  it('keeps a capture-null launched finalized target exact and detaches completed proof', async () => {
    const { broker, registry, backend, output } = await harness();
    let releaseAcquire!: () => void;
    registry.acquireGate = new Promise<void>((resolve) => {
      releaseAcquire = resolve;
    });
    const run = await broker.run({
      session: managedHandle,
      requestId,
      spec: spawnSpec(),
      waitMs: 0,
    });
    if (!run.ok) throw run.error;
    const source = broker.drainSource();
    const target = source
      .capture()
      .find(
        (candidate) =>
          candidate.operationId === run.value.operation.operationId,
      );
    expect(target).toBeDefined();
    expect(target).toMatchObject({ workerIncarnation: null });
    const frozenKey = JSON.stringify(target);
    releaseAcquire();
    await waitUntil(() => backend.spawnInput !== null);
    await completeSuccess(backend, 'drain-finalized');
    await waitUntil(() =>
      source
        .capture()
        .every(
          (candidate) =>
            candidate.operationId !== run.value.operation.operationId,
        ),
    );
    await waitUntil(() => {
      const value = source.observeCaptured(target!);
      return value.kind === 'observed' && value.lifecycleResolved;
    });
    const retained = source.observeCaptured(target!);
    expect(retained).toMatchObject({
      kind: 'observed',
      lifecycleResolved: true,
      terminal: 'succeeded',
      cleanup: { complete: true, certainty: 'proved' },
    });
    expect(retained.kind).toBe('observed');
    if (retained.kind === 'observed') {
      expect(JSON.stringify(retained.target)).toBe(frozenKey);
      expect(retained.target.workerIncarnation).toBeNull();
      (retained.cleanup as { complete: boolean }).complete = false;
      (retained.target.owner as { sessionId: string }).sessionId = 'mutated';
      (retained.target.owner as { hostId: string }).hostId = 'mutated';
    }
    const afterMutation = source.observeCaptured(target!);
    expect(afterMutation).toMatchObject({
      kind: 'observed',
      lifecycleResolved: true,
      terminal: 'succeeded',
      cleanup: { complete: true, certainty: 'proved' },
      target: { owner: { sessionId: owner.sessionId, hostId: owner.hostId } },
    });
    if (afterMutation.kind === 'observed')
      expect(JSON.stringify(afterMutation.target)).toBe(frozenKey);

    const foreign = {
      ...target!,
      requestId: `r1.1700000000102.${'f'.repeat(32)}`,
    };
    expect(source.observeCaptured(foreign)).toMatchObject({
      kind: 'unavailable',
      reason: 'identity-mismatch',
    });
    const settled = await broker.dispose();
    expect(settled.pending).toEqual([]);
    // The retained entry is gone; the bounded completed record proves it and
    // still names the exact frozen target.
    const completed = source.observeCaptured(target!);
    expect(completed).toMatchObject({
      kind: 'observed',
      lifecycleResolved: true,
      terminal: 'succeeded',
      cleanup: { complete: true, certainty: 'proved' },
    });
    expect(completed.kind).toBe('observed');
    if (completed.kind === 'observed') {
      expect(JSON.stringify(completed.target)).toBe(frozenKey);
      (completed.cleanup as { complete: boolean }).complete = false;
      (completed.target.owner as { sessionId: string }).sessionId = 'mutated';
    }
    const afterCompletedMutation = source.observeCaptured(target!);
    expect(afterCompletedMutation).toMatchObject({
      kind: 'observed',
      cleanup: { complete: true, certainty: 'proved' },
      target: { owner: { sessionId: owner.sessionId } },
    });
    if (afterCompletedMutation.kind === 'observed')
      expect(JSON.stringify(afterCompletedMutation.target)).toBe(frozenKey);
    expect(
      source.observeCaptured({
        ...target!,
        operationId: 'op.' + '9'.repeat(32),
      }),
    ).toMatchObject({ kind: 'unavailable', reason: 'owner-missing' });
    expect(await source.cancelCaptured(target!, authority())).toEqual({
      kind: 'already-resolved',
    });
    await output.close();
  });
});

describe('I50 operation error facts', () => {
  const drainAuthority = (drainId: string) => ({
    identity: {
      installationId: 'installation',
      brokerInstance: owner.brokerInstance,
      epoch: 'epoch-i50',
      drainId,
      requestId: `r1.1700000000200.${'a'.repeat(32)}`,
    },
    decisionVersion: 1,
  });

  it('carries the drain decision on a preparation failure it interrupted', async () => {
    const { broker, registry, output } = await harness();
    try {
      let releaseAdmission!: () => void;
      registry.admitGate = new Promise<void>((resolve) => {
        releaseAdmission = resolve;
      });
      const run = await broker.run({
        session: managedHandle,
        requestId,
        spec: spawnSpec(),
        waitMs: 0,
      });
      if (!run.ok) throw run.error;
      const operation = run.value.operation.operationId;
      const source = broker.drainSource();
      const target = source
        .capture()
        .find((item) => item.operationId === operation);
      expect(target).toBeDefined();
      expect(
        await source.cancelCaptured(target!, drainAuthority('drain-i50')),
      ).toEqual({ kind: 'requested' });
      releaseAdmission();
      await waitUntil(() =>
        statusOf(broker, operation).secondaryErrors.some(
          (error) => error.code === 'OPERATION_TERMINAL',
        ),
      );
      const interrupted = statusOf(broker, operation).secondaryErrors.find(
        (error) => error.code === 'OPERATION_TERMINAL',
      );
      expect(interrupted).toMatchObject({
        phase: 'launch',
        drainId: 'drain-i50',
      });
      expect(interrupted).not.toHaveProperty('cleanup');
      expect(interrupted).not.toHaveProperty('partialOutput');
    } finally {
      await broker.dispose();
      await output.close();
    }
  });

  it('adds an observed cleanup proof and a real capture artifact to a later failure', async () => {
    const { broker, backend, output } = await harness();
    try {
      const text = 'captured partial output';
      const run = await broker.run({
        session: managedHandle,
        requestId,
        spec: spawnSpec({ output: { capture: 'artifact' } }),
        waitMs: 0,
      });
      if (!run.ok) throw run.error;
      const operation = run.value.operation.operationId;
      await completeSuccess(backend, text);
      await waitUntil(() => {
        const status = statusOf(broker, operation);
        return status.terminal === 'succeeded' && status.cleanupComplete;
      });
      const before = statusOf(broker, operation);
      const artifact = before.artifacts[0];
      expect(artifact).toBeDefined();
      (backend.spawnInput as SpawnInput).onFailure({
        code: 'NATIVE_ERROR',
        phase: 'running',
        message: 'late native failure after captured output',
        retryable: false,
      });
      const late = statusOf(broker, operation).secondaryErrors.find(
        (error) =>
          error.message === 'late native failure after captured output',
      );
      expect(late).toMatchObject({
        cleanup: { scope: 'job', complete: true },
        partialOutput: { artifact },
      });
      expect(late?.partialOutput?.retainedBytes).toBeGreaterThanOrEqual(
        text.length,
      );
    } finally {
      await broker.dispose();
      await output.close();
    }
  });

  it('leaves drain, cleanup and partial-output facts absent when none exists', async () => {
    const { broker, backend, output } = await harness();
    try {
      backend.spawn = async () => {
        throw new Error('native launch failed');
      };
      const run = await broker.run({
        session: managedHandle,
        requestId,
        spec: spawnSpec(),
        waitMs: 0,
      });
      if (!run.ok) throw run.error;
      const operation = run.value.operation.operationId;
      await waitUntil(() => statusOf(broker, operation).nativeError !== null);
      const failure = statusOf(broker, operation).nativeError!;
      expect(failure.phase).toBe('launch');
      expect(failure).not.toHaveProperty('drainId');
      expect(failure).not.toHaveProperty('cleanup');
      expect(failure).not.toHaveProperty('partialOutput');
    } finally {
      await broker.dispose();
      await output.close();
    }
  });
});

describe('I51 write-fence status', () => {
  it('returns the declared write-fence status for queued, applied and already-applied fences', async () => {
    const { broker, backend, output } = await harness({ stdin: 'pipe' });
    try {
      const run = await broker.run({
        session: managedHandle,
        requestId,
        spec: spawnSpec({ stdin: 'pipe' }),
        waitMs: 50,
      });
      if (!run.ok) throw run.error;
      await waitUntil(() => backend.spawnInput !== null);
      const selector = {
        operation: run.value.operation.operationId,
        streamNumber: 3,
        direction: 'in' as const,
      };
      const knownWrite = await broker.write({
        session: managedHandle,
        selector,
        writeId: 'fence-known-write',
        offset: 0,
        bytes: Uint8Array.from([1, 2, 3, 4]),
      });
      expect(knownWrite.ok).toBe(true);
      let calls = 0;
      backend.closeStdin = async (input) => {
        calls += 1;
        return {
          kind: 'accepted',
          fence: calls === 1 ? 'queued' : 'applied',
          finalOffset: input.finalOffset,
        };
      };
      const queued = await broker.closeStdin({
        session: managedHandle,
        selector,
        finalOffset: 4,
      });
      expect(queued.ok).toBe(true);
      if (queued.ok) {
        expect(queued.value).toMatchObject({
          kind: 'write-fence',
          action: 'shutdown-write',
          fence: 'queued',
        });
        expect(Object.keys(queued.value).sort()).toEqual([
          'action',
          'counters',
          'fence',
          'kind',
        ]);
        expect(queued.value.counters).toMatchObject({
          accepted: 4,
          written: 4,
        });
      }
      const applied = await broker.closeStdin({
        session: managedHandle,
        selector,
        finalOffset: 4,
      });
      expect(applied.ok).toBe(true);
      if (applied.ok) {
        expect(applied.value).toMatchObject({
          kind: 'write-fence',
          action: 'shutdown-write',
          fence: 'applied',
        });
      }
      const already = await broker.closeStdin({
        session: managedHandle,
        selector,
        finalOffset: 4,
      });
      expect(already.ok).toBe(true);
      if (already.ok) {
        expect(already.value).toMatchObject({
          kind: 'write-fence',
          action: 'shutdown-write',
          fence: 'applied',
        });
        expect(Object.keys(already.value).sort()).toEqual([
          'action',
          'counters',
          'fence',
          'kind',
        ]);
      }
      expect(calls).toBe(2);
    } finally {
      await broker.dispose();
      await output.close();
    }
  });
});

describe('D16 pending post-terminal admission commit', () => {
  // admission.lookup throws this structured retryable state while a
  // post-terminal commit is still pending. io_lookup answers it unchanged, so an
  // identical io_run retry must report it too instead of flattening it into a
  // non-retryable INTERNAL from the tool guard.
  it('returns the structured retryable pending state instead of throwing', async () => {
    const { broker, admission, backend, output } = await harness();
    const pending = {
      code: 'INTERNAL',
      phase: 'admission',
      message: 'admission commit is still pending',
      retryable: true,
      certainty: 'uncertain',
      nextStep: 'retry lookup after the admission settles',
    };
    (admission as unknown as { lookup: () => Promise<never> }).lookup =
      async () => {
        throw pending;
      };
    try {
      const run = await broker.run({
        session: managedHandle,
        requestId,
        spec: spawnSpec(),
        waitMs: 1,
      });
      expect(run.ok).toBe(false);
      if (run.ok) throw new Error('a pending admission was admitted');
      expect(run.error).toMatchObject({
        code: 'INTERNAL',
        phase: 'admission',
        retryable: true,
        nextStep: pending.nextStep,
      });
      // Nothing was created and nothing was dispatched.
      expect(backend.spawnInput).toBe(null);
      const listed = broker.list({ session: managedHandle });
      expect(listed.ok && listed.value.operations).toEqual([]);
    } finally {
      await broker.dispose();
      await output.close();
    }
  });
});

describe('D1/D3 start admission and encoded preview budget', () => {
  // DED-02 / api.md REQUEST_CLOCK_SKEW: admission for every start, before any
  // side effect. io_run creates a provisional entry before its durable
  // admission, so the shared precheck must refuse first.
  it('DED-02 refuses a skewed io_run request ID before any provisional entry', async () => {
    const { broker, admission, backend, output } = await harness();
    const prechecked: string[] = [];
    (admission as AdmissionService).precheckFresh = async (id) => {
      prechecked.push(id);
      return {
        code: 'REQUEST_CLOCK_SKEW',
        phase: 'admission',
        message: 'requestId timestamp is too far in the future',
        retryable: true,
      };
    };
    try {
      const run = await broker.run({
        session: managedHandle,
        requestId,
        spec: spawnSpec(),
        waitMs: 1,
      });
      expect(run.ok).toBe(false);
      if (run.ok) throw new Error('a skewed request ID was admitted');
      expect(run.error.code).toBe('REQUEST_CLOCK_SKEW');
      expect(prechecked).toEqual([requestId]);
      expect(backend.spawnInput).toBe(null);
      const listed = broker.list({ session: managedHandle });
      expect(listed.ok && listed.value.operations).toEqual([]);
    } finally {
      await broker.dispose();
      await output.close();
    }
  });

  // TIME-01.2 / TIME-01.7: the preview is paged after the reply's mandatory
  // parts are reserved, so its encoded budget comes from the MCP layer.
  it('TIME-01.2 pages the io_run and io_wait previews within the reserved encoded budget', async () => {
    const budgets: number[] = [];
    const { broker, backend, output } = await harness({
      wrapStore: (store) =>
        ({
          ...store,
          prepare: (...args: Parameters<OutputStore['prepare']>) =>
            store.prepare(...args),
          read: (request: Parameters<OutputStore['read']>[0]) =>
            store.read(request),
          preview: (request: Parameters<OutputStore['preview']>[0]) => {
            budgets.push(request.maxEncodedBytes);
            return store.preview(request);
          },
        }) as OutputStore,
    });
    try {
      const probes: string[] = [];
      const run = await broker.run({
        session: managedHandle,
        requestId,
        spec: spawnSpec(),
        waitMs: 2_000,
        outputBudget: (withoutOutput) => {
          probes.push('operation' in withoutOutput ? 'run' : 'wait');
          return 1_234;
        },
      });
      if (!run.ok) throw run.error;
      await waitUntil(() => backend.spawnInput !== null);
      await backend.spawnInput!.onOutput('stdout', {
        offset: 0,
        bytes: Buffer.from('x'.repeat(4096)),
        observation: null,
      });
      const waited = await broker.wait({
        session: managedHandle,
        operation: run.value.operation.operationId,
        cursor: { stdout: 0 },
        // A version already behind returns at once, leaving the window to the preview.
        afterVersion: 0,
        maxWaitMs: 1_000,
        outputBudget: (withoutOutput) => {
          probes.push('operation' in withoutOutput ? 'run' : 'wait');
          expect('cursor' in withoutOutput).toBe(true);
          return 2_345;
        },
      });
      if (!waited.ok) throw waited.error;
      expect(probes).toContain('wait');
      expect(budgets).toContain(2_345);
      for (const budget of budgets) expect([1_234, 2_345]).toContain(budget);
      const encoded = Buffer.byteLength(
        JSON.stringify(waited.value.output ?? {}),
        'utf8',
      );
      expect(encoded).toBeLessThanOrEqual(2_345);
    } finally {
      await broker.dispose();
      await output.close();
    }
  });
});
