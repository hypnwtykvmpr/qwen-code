import { randomBytes } from 'node:crypto';
import { mkdtemp, rm, writeFile } from 'node:fs/promises';
import os from 'node:os';
import path from 'node:path';
import { Client } from '@modelcontextprotocol/sdk/client/index.js';
import { InMemoryTransport } from '@modelcontextprotocol/sdk/inMemory.js';
import { expect, it } from 'vitest';
import { createExperimentalNodeReplMcpServer } from './experimental-server.js';
import { sessionHandle } from './sessions/registry.js';
import type {
  CapabilitiesResult,
  OperationError,
  OperationStatus,
  SessionDescriptor,
  ToolResult,
} from './io/types.js';
import type { ReadToolResult, RunResult, WaitResult } from './io/operations.js';

// Explicit provisioned development bundle; this is not platform qualification.
const nativeRoot = process.env['NATIVE_IO_DEVELOPMENT_ROOT'];
if (nativeRoot === undefined) {
  throw new Error(
    'NATIVE_IO_DEVELOPMENT_ROOT is required; the win32 vitest globalSetup must provision it.',
  );
}
const bytePath =
  process.env['NATIVE_IO_BYTE_PATH'] === 'node-reference'
    ? 'node-reference'
    : 'rust';
const launchFailure: OperationError = {
  code: 'NATIVE_ERROR',
  phase: 'launch',
  message: 'CreateProcessW failed',
  retryable: false,
  nativeCode: 'NATIVE_LAUNCH_FAILED',
};

it(`runs real ${bytePath} pipelines through MCP on the provisioned bundle`, async () => {
  const root = await mkdtemp(path.join(os.tmpdir(), 'native-pipeline-'));
  const runtime = await createExperimentalNodeReplMcpServer(
    {
      cwd: root,
      homeDir: root,
      tmpRootDir: path.join(root, 'kernels'),
      readableRoots: [root],
    },
    {
      stateDirectory: path.join(root, 'state'),
      nativeRoot: nativeRoot!,
      bytePath,
      preloadCua: false,
    },
  );
  const client = new Client({ name: 'native-pipeline-probe', version: '1' });
  const [a, b] = InMemoryTransport.createLinkedPair();
  async function call<T>(
    name: string,
    args: Record<string, unknown>,
  ): Promise<T> {
    const reply = await client.callTool({ name, arguments: args });
    const envelope = reply.structuredContent as unknown as ToolResult<T>;
    expect(envelope).toMatchObject({
      ok: true,
      response: { serverTime: expect.any(String) },
    });
    if (!envelope.ok) throw new Error(JSON.stringify(envelope));
    return envelope.result;
  }
  const requestId = () =>
    `r1.${runtime.admission.retryTimestamp()}.${randomBytes(16).toString('hex')}`;
  try {
    expect(runtime.native.backend).not.toBeNull();
    await runtime.server.connect(b);
    await client.connect(a);
    const descriptor = await call<SessionDescriptor>('session_open', {
      requestId: requestId(),
      cwd: root,
    });
    const session = sessionHandle(
      descriptor.sessionId,
      descriptor.generation,
      descriptor,
    );
    async function settled(
      operation: string,
      requireOutput = true,
    ): Promise<OperationStatus> {
      const deadline = performance.now() + 30_000;
      let status: OperationStatus;
      do {
        const result = await call<WaitResult>('io_wait', {
          session,
          operation,
          maxWaitMs: 100,
        });
        status = result.status;
        if (
          status.terminal !== null &&
          status.cleanupComplete &&
          (!requireOutput || status.outputComplete)
        ) {
          const record = await runtime.admission
            .lookup(status.requestId)
            .catch((error: { code?: string; retryable?: boolean }) => {
              if (error.code === 'INTERNAL' && error.retryable === true)
                return null;
              throw error;
            });
          if (record?.lifecycleResolvedAt != null) return status;
        }
        await new Promise((resolve) => setTimeout(resolve, 20));
      } while (performance.now() < deadline);
      throw new Error(`Operation failed to settle: ${JSON.stringify(status)}`);
    }
    async function readStream(
      operation: string,
      streamNumber: number,
    ): Promise<string> {
      const bytes = await call<ReadToolResult>('io_read', {
        session,
        selector: { operation, streamNumber, direction: 'out' },
        cursor: 0,
        maxBytes: 4096,
        decoder: 'bytes',
      });
      return Buffer.from(bytes.data, 'base64').toString('utf8');
    }

    // The provisioned worker advertises pipelines, and the capability table
    // publishes the positive branch this manifest selects.
    const capabilities = await call<CapabilitiesResult>('io_capabilities', {});
    expect(capabilities.capabilities.features['io.process.pipeline']).toEqual({
      supported: true,
      detail:
        'Native linear byte pipelines with strict or managed consumer completion, bounded internal relays, selective stage cleanup and per-stage stderr. Fixed or inherited stage deadlines are supported.',
    });
    // The provisioned manifest owns the answer before any worker starts: the
    // adapter is provisioned, so a client that asks first is not told false.
    expect(capabilities.capabilities.features['io.pipe.named-one-way']).toEqual(
      {
        supported: true,
        detail:
          'Native one-way named pipes with one declared direction and a one-direction close.',
      },
    );
    // A real listener starts the pipe worker. Its hello declares the one-way
    // adapter, which may only narrow the provisioned answer, never create it.
    const pipes = runtime.native.backend!.pipeTransport;
    const nativeNow = () => runtime.native.backend!.clock().nowMs();
    const listener = await pipes.listen({
      owner: {
        hostId: descriptor.hostId,
        brokerInstance: descriptor.brokerInstance,
        sessionId: descriptor.sessionId,
        generation: descriptor.generation,
      },
      requestId: requestId(),
      endpointId: 'ep.one-way',
      listenerId: 'ls.one-way',
      endpoint: {
        kind: 'windows-pipe',
        path: '\\\\.\\pipe\\nr-one-way-' + randomBytes(8).toString('hex'),
      },
      consumerMode: 'live',
      maxConnections: 1,
      deadlineNativeMs: nativeNow() + 20_000,
      signal: new AbortController().signal,
    });
    const live = await call<CapabilitiesResult>('io_capabilities', {});
    expect(live.capabilities.features['io.pipe.named-one-way']).toEqual({
      supported: true,
      detail:
        'Native one-way named pipes with one declared direction and a one-direction close.',
    });
    await listener.close({ deadlineNativeMs: nativeNow() + 20_000 });

    // A strict two-stage run: the first stage's stdout is the internal edge, its
    // stderr is a captured artifact, and the final stage's stdout is the
    // operation output.
    const strict = await call<RunResult>('io_run', {
      session,
      requestId: requestId(),
      spec: {
        kind: 'pipeline',
        stages: [
          {
            program: process.execPath,
            args: [
              '-e',
              'process.stderr.write("first-stage-stderr");process.stdout.write("edge-bytes");',
            ],
            output: { captureStderr: 'artifact' },
          },
          {
            program: process.execPath,
            args: ['-e', 'process.stdin.pipe(process.stdout);'],
          },
        ],
        stdin: 'closed',
        completion: 'strict',
        output: { capture: 'artifact' },
        deadlineMs: 20_000,
      },
    });
    const strictStatus = await settled(strict.operation.operationId);
    expect(strictStatus).toMatchObject({
      terminal: 'succeeded',
      terminalCause: { kind: 'exited', exitCode: 0, signal: null },
      outputComplete: true,
      cleanupComplete: true,
      resolved: { backend: bytePath, cleanupScope: 'job' },
    });
    expect(strictStatus.retirements).toBeUndefined();
    expect(
      strictStatus.stages.map((stage) => ({
        index: stage.index,
        launch: stage.launch,
        launchError: stage.launchError,
        state: stage.state,
        terminal: stage.terminal,
        exitCode: stage.exitCode,
        signal: stage.signal,
        counters: stage.counters,
        cleanup: stage.cleanup,
      })),
    ).toEqual([
      {
        index: 0,
        launch: 'launched',
        launchError: null,
        state: 'draining',
        terminal: 'succeeded',
        exitCode: 0,
        signal: null,
        counters: { stdin: null, stdout: null, stderr: 18 },
        cleanup: { scope: 'job', complete: true, certainty: 'proved' },
      },
      {
        index: 1,
        launch: 'launched',
        launchError: null,
        state: 'draining',
        terminal: 'succeeded',
        exitCode: 0,
        signal: null,
        counters: { stdin: null, stdout: 10, stderr: 0 },
        cleanup: { scope: 'job', complete: true, certainty: 'proved' },
      },
    ]);
    // An internal edge is never listed as an exposed stream.
    expect(
      strictStatus.streams.some(
        (stream) =>
          stream.stageIndex === 0 && stream.stream.kind === 'process-stdout',
      ),
    ).toBe(false);
    const edgeStream = strictStatus.streams.find(
      (stream) =>
        stream.stageIndex === 1 && stream.stream.kind === 'process-stdout',
    )!;
    expect(
      await readStream(
        strict.operation.operationId,
        edgeStream.stream.streamNumber,
      ),
    ).toBe('edge-bytes');
    const stderrStream = strictStatus.streams.find(
      (stream) =>
        stream.stageIndex === 0 && stream.stream.kind === 'process-stderr',
    )!;
    expect(
      await readStream(
        strict.operation.operationId,
        stderrStream.stream.streamNumber,
      ),
    ).toBe('first-stage-stderr');
    // The captured stage stderr publishes a real artifact receipt covering the
    // exact bytes the stage wrote.
    expect(strictStatus.stages[0]?.stderrArtifact).toMatchObject({
      origin: {
        kind: 'operation',
        operationId: strict.operation.operationId,
        name: 'stderr',
        direction: 'out',
      },
      byteRange: { start: 0, end: 18 },
      state: 'complete',
      digest: null,
      mediaType: 'application/octet-stream',
    });
    expect(strictStatus.stages[1]?.stderrArtifact).toBeNull();

    // Consumer completion: the relay feeds the consumer, the consumer's exit
    // retires the live producer, and the operation succeeds without waiting for
    // that producer.
    const consumer = await call<RunResult>('io_run', {
      session,
      requestId: requestId(),
      spec: {
        kind: 'pipeline',
        stages: [
          {
            program: process.execPath,
            args: [
              '-e',
              'process.stdout.write("relay-consumed\\n");setInterval(()=>process.stdout.write("."),10);',
            ],
          },
          {
            program: process.execPath,
            args: [
              '-e',
              'let b="";process.stdin.on("data",(d)=>{b+=d;if(b.includes("\\n"))process.stdout.write("consumer:"+b.trim(),()=>process.exit(0));});',
            ],
          },
        ],
        stdin: 'closed',
        completion: 'consumer',
        output: { capture: 'artifact' },
        deadlineMs: 20_000,
      },
    });
    const consumerStatus = await settled(consumer.operation.operationId);
    expect(consumerStatus).toMatchObject({
      terminal: 'succeeded',
      terminalCause: { kind: 'exited', exitCode: 0, signal: null },
      outputComplete: true,
      cleanupComplete: true,
    });
    expect(consumerStatus.retirements).toEqual([
      {
        sequence: 1,
        cutConsumerStageIndex: 1,
        edgeIndex: 0,
        reason: 'consumer-success',
        affectedPrefix: [0],
        targets: [{ stageIndex: 0, root: 'live' }],
        atNativeMs: expect.any(Number),
      },
    ]);
    expect(
      consumerStatus.stages.map((stage) => ({
        index: stage.index,
        launch: stage.launch,
        launchError: stage.launchError,
        state: stage.state,
        terminal: stage.terminal,
        exitCode: stage.exitCode,
        retirement: stage.retirement,
      })),
    ).toEqual([
      {
        index: 0,
        launch: 'launched',
        launchError: null,
        state: 'draining',
        terminal: 'retired',
        exitCode: 0,
        retirement: {
          decisionSequence: 1,
          scope: 'stage-job',
          status: 'retired',
          stop: {
            method: 'terminate-job',
            revision: expect.any(Number),
            status: 'completed',
            error: null,
            atNativeMs: expect.any(Number),
          },
        },
      },
      {
        index: 1,
        launch: 'launched',
        launchError: null,
        state: 'draining',
        terminal: 'succeeded',
        exitCode: 0,
        retirement: undefined,
      },
    ]);
    const consumerStream = consumerStatus.streams.find(
      (stream) =>
        stream.stageIndex === 1 && stream.stream.kind === 'process-stdout',
    )!;
    const consumerOutput = await readStream(
      consumer.operation.operationId,
      consumerStream.stream.streamNumber,
    );
    // The producer keeps writing dots until the consumer's exit retires it, so
    // bytes already relayed behind the first line are legitimately echoed by
    // the consumer. Its own marker must be present, and any remainder must be
    // the producer's later bytes rather than relay corruption.
    const [consumerLine, ...consumerRest] = consumerOutput.split('\n');
    expect(consumerLine).toBe('consumer:relay-consumed');
    expect(consumerRest.join('\n')).toMatch(/^\.*$/);

    // An explicit stage deadline, not the graph deadline, times the graph out.
    const deadline = await call<RunResult>('io_run', {
      session,
      requestId: requestId(),
      spec: {
        kind: 'pipeline',
        stages: [
          {
            program: process.execPath,
            args: ['-e', 'setTimeout(()=>{},60000);'],
            deadlineMs: 1000,
          },
          {
            program: process.execPath,
            args: ['-e', 'setTimeout(()=>{},60000);'],
            deadlineMs: 1000,
          },
        ],
        stdin: 'closed',
        completion: 'strict',
        output: { capture: 'preview' },
        deadlineMs: 20_000,
      },
    });
    const deadlineStatus = await settled(deadline.operation.operationId, false);
    expect(deadlineStatus).toMatchObject({
      terminal: 'timed_out',
      terminalCause: {
        kind: 'deadline',
        source: 'stage',
        stageIndices: [0, 1],
      },
      cleanupComplete: true,
    });
    expect(
      deadlineStatus.stages.map((stage) => ({
        index: stage.index,
        launch: stage.launch,
        launchError: stage.launchError,
        terminal: stage.terminal,
        exitCode: stage.exitCode,
      })),
    ).toEqual([
      {
        index: 0,
        launch: 'launched',
        launchError: null,
        terminal: 'timed_out',
        exitCode: 0,
      },
      {
        index: 1,
        launch: 'launched',
        launchError: null,
        terminal: 'timed_out',
        exitCode: 0,
      },
    ]);

    // A stage whose file exists but cannot be executed publishes the worker's
    // launch error on that stage, and the later stage never launches.
    const badExecutable = path.join(root, 'bad-executable.exe');
    await writeFile(badExecutable, 'not a portable executable');
    const launch = await call<RunResult>('io_run', {
      session,
      requestId: requestId(),
      spec: {
        kind: 'pipeline',
        stages: [
          { program: badExecutable },
          { program: process.execPath, args: ['-e', '0;'] },
        ],
        stdin: 'closed',
        completion: 'strict',
        output: { capture: 'artifact' },
        deadlineMs: 20_000,
      },
    });
    const launchStatus = await settled(launch.operation.operationId, false);
    expect(launchStatus).toMatchObject({
      terminal: 'failed',
      terminalCause: { kind: 'launch-failure', error: launchFailure },
      cleanupComplete: true,
    });
    expect(
      launchStatus.stages.map((stage) => ({
        index: stage.index,
        launch: stage.launch,
        launchError: stage.launchError,
        state: stage.state,
        terminal: stage.terminal,
        exitCode: stage.exitCode,
      })),
    ).toEqual([
      {
        index: 0,
        launch: 'failed',
        launchError: launchFailure,
        state: 'draining',
        terminal: 'failed',
        exitCode: null,
      },
      {
        index: 1,
        launch: 'not-launched',
        launchError: null,
        state: 'draining',
        terminal: null,
        exitCode: null,
      },
    ]);
  } finally {
    await runtime.server.close();
    await client.close();
    await rm(root, { recursive: true, force: true });
  }
});
