import { createHash, randomBytes } from 'node:crypto';
import { mkdtemp, readFile, rm, stat, writeFile } from 'node:fs/promises';
import os from 'node:os';
import path from 'node:path';
import { Client } from '@modelcontextprotocol/sdk/client/index.js';
import { InMemoryTransport } from '@modelcontextprotocol/sdk/inMemory.js';
import { expect, it, vi } from 'vitest';
import { createExperimentalNodeReplMcpServer } from './experimental-server.js';
import { sessionHandle } from './sessions/registry.js';

/**
 * A required tee's OS write is the one injected failure in this suite: an
 * ENOSPC on the named sink exercises the real capture and broker failure path
 * without substituting the operation itself.
 */
const teeFault = vi.hoisted(() => ({ enabled: false }));
vi.mock('node:fs/promises', async (importOriginal) => {
  const original = await importOriginal<typeof import('node:fs/promises')>();
  return {
    ...original,
    open: async (...args: Parameters<typeof original.open>) => {
      const handle = await original.open(...args);
      if (!teeFault.enabled || !String(args[0]).endsWith('failing-tee.bin'))
        return handle;
      return new Proxy(handle, {
        get(target, property, receiver) {
          if (property === 'write')
            return async () => {
              const error = new Error('no space left on device');
              (error as NodeJS.ErrnoException).code = 'ENOSPC';
              throw error;
            };
          const value = Reflect.get(target, property, receiver);
          return typeof value === 'function' ? value.bind(target) : value;
        },
      });
    },
  };
});
import type {
  CapabilitiesResult,
  DiagnosticBundle,
  SessionDescriptor,
  ToolResult,
  OperationStatus,
  JsStatus,
  JsResult,
} from './io/types.js';
import type {
  CancelToolResult,
  RunResult,
  ReadToolResult,
  WriteToolResult,
  WaitResult,
} from './io/operations.js';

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
it(`runs ${bytePath} processes through MCP with retained bytes, deduplication and proved cleanup`, async () => {
  const root = await mkdtemp(path.join(os.tmpdir(), 'native-endpoint-'));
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
  const client = new Client({ name: 'native-development-probe', version: '1' });
  const [a, b] = InMemoryTransport.createLinkedPair();
  async function call<T>(
    name: string,
    args: Record<string, unknown>,
  ): Promise<T> {
    const reply = await client.callTool({ name, arguments: args });
    const envelope = reply.structuredContent as unknown as ToolResult<T>;
    if (!envelope.ok) throw new Error(`${name}: ${JSON.stringify(envelope)}`);
    expect(envelope).toMatchObject({
      ok: true,
      response: { serverTime: expect.any(String) },
    });
    return envelope.result;
  }
  /**
   * An identical io_run retry can arrive while the first admission commit is
   * still pending. The product answers that retryable state, and a client
   * retries the same request identity; a different refusal is a real one.
   */
  async function callAdmitting<T>(
    name: string,
    args: Record<string, unknown>,
  ): Promise<T> {
    const deadline = performance.now() + 30_000;
    for (;;) {
      const reply = await client.callTool({ name, arguments: args });
      const envelope = reply.structuredContent as unknown as ToolResult<T>;
      if (envelope.ok) {
        expect(envelope).toMatchObject({
          ok: true,
          response: { serverTime: expect.any(String) },
        });
        return envelope.result;
      }
      if (
        envelope.error.code === 'INTERNAL' &&
        envelope.error.retryable === true &&
        performance.now() < deadline
      ) {
        await new Promise((resolve) => setTimeout(resolve, 25));
        continue;
      }
      throw new Error(`${name}: ${JSON.stringify(envelope)}`);
    }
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
      const deadline = performance.now() + 12_000;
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
    const id = requestId();
    const teedPath = path.join(root, 'teed.bin');
    const spec = {
      kind: 'spawn',
      mode: 'bytes',
      program: process.execPath,
      args: ['-e', 'process.stdout.write(Buffer.alloc(100000, 65));'],
      output: {
        capture: 'artifact',
        tee: [{ sink: 'file', path: teedPath, overwrite: true }],
        digest: 'sha-256',
      },
      deadlineMs: 10_000,
    };
    const run = await call<RunResult>('io_run', {
      session,
      requestId: id,
      spec,
    });
    const duplicate = await callAdmitting<RunResult>('io_run', {
      session,
      requestId: id,
      spec,
    });
    expect(duplicate.operation.operationId).toBe(run.operation.operationId);
    const status = await settled(run.operation.operationId);
    expect(status).toMatchObject({
      terminal: 'succeeded',
      outputComplete: true,
      cleanupComplete: true,
      resolved: { backend: bytePath },
    });
    const stdout = status.streams.find(
      (stream) => stream.stream.kind === 'process-stdout',
    )!;
    const bytes = await call<ReadToolResult>('io_read', {
      session,
      selector: {
        operation: run.operation.operationId,
        streamNumber: stdout.stream.streamNumber,
        direction: 'out',
      },
      cursor: 0,
      maxBytes: 100_000,
      decoder: 'bytes',
    });
    expect(Buffer.from(bytes.data, 'base64')).toEqual(
      Buffer.alloc(100_000, 65),
    );
    expect(bytes.cursor).toBe(100_000);
    expect(status.artifacts).toHaveLength(1);
    expect(status.artifacts[0]?.digest).toEqual({
      algorithm: 'sha-256',
      hex: createHash('sha256').update(Buffer.alloc(100_000, 65)).digest('hex'),
    });
    expect(await readFile(teedPath)).toEqual(Buffer.alloc(100_000, 65));

    // A required tee whose OS write fails latches a resource cause on the real
    // operation, never a silent success or a launch failure.
    teeFault.enabled = true;
    try {
      const failing = await call<RunResult>('io_run', {
        session,
        requestId: requestId(),
        spec: {
          kind: 'spawn',
          mode: 'bytes',
          program: process.execPath,
          args: ['-e', 'process.stdout.write("tee-failure");'],
          output: {
            capture: 'preview',
            tee: [
              {
                sink: 'file',
                path: path.join(root, 'failing-tee.bin'),
                overwrite: true,
              },
            ],
          },
          deadlineMs: 10_000,
        },
      });
      let failed: OperationStatus | undefined;
      const failureDeadline = performance.now() + 10_000;
      while (performance.now() < failureDeadline) {
        const snapshot = await call<OperationStatus>('io_status', {
          session,
          operation: failing.operation.operationId,
        });
        if (snapshot.terminal !== null) {
          failed = snapshot;
          break;
        }
        await new Promise((resolve) => setTimeout(resolve, 20));
      }
      expect(failed?.terminal).toBe('failed');
      expect(failed?.terminalCause).toMatchObject({
        kind: 'resource',
        error: { code: 'DISK_FULL', phase: 'write' },
      });
    } finally {
      teeFault.enabled = false;
    }

    // A relative file input belongs to the captured operation cwd, and does
    // not expose a broker-writable stdin stream.
    const filePayload = Buffer.from('file input\0with exact bytes\n');
    await writeFile(path.join(root, 'input file.bin'), filePayload);
    const fileRun = await call<RunResult>('io_run', {
      session,
      requestId: requestId(),
      spec: {
        kind: 'spawn',
        mode: 'bytes',
        program: process.execPath,
        args: ['-e', 'process.stdin.pipe(process.stdout);'],
        stdin: { file: 'input file.bin' },
        output: { capture: 'artifact' },
        deadlineMs: 10_000,
      },
    });
    const fileStatus = await settled(fileRun.operation.operationId);
    expect(fileStatus.terminal).toBe('succeeded');
    expect(
      fileStatus.streams.some(
        (stream) => stream.stream.kind === 'process-stdin',
      ),
    ).toBe(false);
    const fileOut = fileStatus.streams.find(
      (stream) => stream.stream.kind === 'process-stdout',
    )!;
    const fileBytes = await call<ReadToolResult>('io_read', {
      session,
      selector: {
        operation: fileRun.operation.operationId,
        streamNumber: fileOut.stream.streamNumber,
        direction: 'out',
      },
      maxBytes: 4096,
      decoder: 'bytes',
    });
    expect(Buffer.from(fileBytes.data, 'base64')).toEqual(filePayload);

    const missingInput = await call<RunResult>('io_run', {
      session,
      requestId: requestId(),
      spec: {
        kind: 'spawn',
        mode: 'bytes',
        program: process.execPath,
        args: [
          '-e',
          'require("node:fs").writeFileSync("unexpected-file-child", "launched");',
        ],
        stdin: { file: 'missing input.bin' },
        deadlineMs: 10_000,
      },
    });
    expect(
      (await settled(missingInput.operation.operationId, false)).terminal,
    ).toBe('failed');
    await expect(
      stat(path.join(root, 'unexpected-file-child')),
    ).rejects.toMatchObject({ code: 'ENOENT' });

    const echo = await call<RunResult>('io_run', {
      session,
      requestId: requestId(),
      spec: {
        kind: 'spawn',
        mode: 'bytes',
        program: process.execPath,
        args: ['-e', 'process.stdin.pipe(process.stdout);'],
        stdin: 'pipe',
        output: { capture: 'artifact', lineTimestamps: 'observed' },
        // This test is about retained bytes and dedup, not the operation deadline.
        deadlineMs: 60_000,
      },
    });
    let stdin = echo.status.streams.find(
      (stream) => stream.stream.kind === 'process-stdin',
    );
    const liveStatus = async () =>
      call<OperationStatus>('io_status', {
        session,
        operation: echo.operation.operationId,
      });
    for (let attempt = 0; stdin === undefined && attempt < 100; attempt += 1) {
      const snapshot = await liveStatus();
      stdin = snapshot.streams.find(
        (stream) => stream.stream.kind === 'process-stdin',
      );
      if (stdin === undefined)
        await new Promise((resolve) => setTimeout(resolve, 10));
    }
    if (stdin === undefined) {
      throw new Error(
        'io_run did not expose a process-stdin stream: ' +
          JSON.stringify(
            (await liveStatus()).streams.map((stream) => stream.stream.kind),
          ),
      );
    }
    // A stream view can exist before the operation is runnable; a write is only
    // meaningful once the broker reports the operation running.
    for (let attempt = 0; attempt < 300; attempt += 1) {
      const snapshot = await liveStatus();
      if (snapshot.state === 'running' && snapshot.terminal === null) break;
      if (snapshot.terminal !== null)
        throw new Error(
          'echo operation terminalized before the write: ' +
            String(snapshot.terminal),
        );
      await new Promise((resolve) => setTimeout(resolve, 10));
    }
    const selector = {
      operation: echo.operation.operationId,
      streamNumber: stdin.stream.streamNumber,
      direction: 'in',
    };
    const payload = Buffer.alloc(2304, 90);
    const written = await call<WriteToolResult>('io_write', {
      session,
      selector,
      writeId: 'echo-1',
      offset: 0,
      data: payload.toString('base64'),
      encoding: 'base64',
    });
    expect(written.nextOffset).toBe(payload.length);
    // The retained write acknowledgement is the replayable horizon.
    const afterWrite = await liveStatus();
    const writtenStdin = afterWrite.streams.find(
      (stream) => stream.stream.kind === 'process-stdin',
    );
    expect(writtenStdin?.oldestReplayableOffset).toBe(0);
    const retry = await call<WriteToolResult>('io_write', {
      session,
      selector,
      writeId: 'echo-1',
      offset: 0,
      data: payload.toString('base64'),
      encoding: 'base64',
    });
    expect(retry.replayed).toBe(true);
    await call('io_close_stdin', {
      session,
      selector,
      finalOffset: payload.length,
    });
    const echoed = await settled(echo.operation.operationId);
    expect(echoed.terminal).toBe('succeeded');
    expect(
      echoed.streams.find((stream) => stream.stream.kind === 'process-stdin')
        ?.counters,
    ).toMatchObject({ accepted: 2304, written: 2304, discarded: 0 });
    const out = echoed.streams.find(
      (stream) => stream.stream.kind === 'process-stdout',
    )!;
    // A captured stream that observed line timestamps reports its index state.
    expect(out.lineTiming).toMatchObject({
      mode: 'observed',
      coverage: expect.any(String),
    });
    expect(typeof out.lineTiming?.indexing).toBe('boolean');
    const echoedBytes = await call<ReadToolResult>('io_read', {
      session,
      selector: {
        operation: echo.operation.operationId,
        streamNumber: out.stream.streamNumber,
        direction: 'out',
      },
      maxBytes: 4096,
      decoder: 'bytes',
    });
    expect(Buffer.from(echoedBytes.data, 'base64')).toEqual(payload);

    const cellStart = await call<JsResult>('js', {
      session,
      requestId: requestId(),
      code: `let ioProcess = await nodeRepl.io.spawn({
          requestId: nodeRepl.io.newRequestId(), mode: 'bytes',
          program: ${JSON.stringify(process.execPath)},
          args: ['-e', 'process.stdout.write("cell-output")'],
          output: { capture: 'artifact' }
        }); nodeRepl.write(ioProcess.operationId);`,
    });
    expect(cellStart.terminal).toBe('succeeded');
    expect(cellStart.operations).toHaveLength(1);
    await settled(cellStart.operations[0]!.operationId);
    const cellRead = await call<JsResult>('js', {
      session,
      requestId: requestId(),
      code: `if (Object.getPrototypeOf(nodeRepl.io.spawn) !== Object.getPrototypeOf(async () => {}) || ioProcess.status.constructor !== Function)
            throw new Error('managed I/O functions escaped the VM realm');
          await ioProcess.ready();
          nodeRepl.write((await ioProcess.readRetained({
            stream: ioProcess.streams.stdout, cursor: 0, maxBytes: 64, decoder: 'utf-8'
          })).data);`,
    });
    expect(cellRead.terminal).toBe('succeeded');
    expect(cellRead.text).toContain('cell-output');

    // The originating cell owns this lifetime even when a later cell retries
    // the same start. Completion cancels the child without rebinding it.
    const boundId = requestId();
    const boundSpec = {
      mode: 'bytes',
      program: process.execPath,
      args: ['-e', 'setTimeout(() => {}, 30000);'],
      lifetime: 'cell',
      deadlineMs: 20_000,
    };
    const boundCell = await call<JsResult>('js', {
      session,
      requestId: requestId(),
      code: `let boundProcess = await nodeRepl.io.spawn(${JSON.stringify({ ...boundSpec, requestId: boundId })});
          for (;;) { const ready = await boundProcess.ready();
            if (ready.launched) break;
            if (ready.status.terminal !== null) throw new Error('cell child failed before launch');
          }
          nodeRepl.write(boundProcess.operationId);`,
    });
    expect(boundCell.terminal).toBe('succeeded');
    expect(boundCell.operations).toHaveLength(1);
    const boundStatus = await settled(
      boundCell.operations[0]!.operationId,
      false,
    );
    expect(boundStatus).toMatchObject({
      lifetime: 'cell',
      terminal: 'cancelled',
      cleanupComplete: true,
    });
    const boundRetry = await call<JsResult>('js', {
      session,
      requestId: requestId(),
      code: `nodeRepl.write((await nodeRepl.io.spawn(${JSON.stringify({ ...boundSpec, requestId: boundId })})).operationId);`,
    });
    expect(boundRetry.terminal).toBe('succeeded');
    expect(boundRetry.operations[0]?.operationId).toBe(boundStatus.operationId);
    const unbound = await client.callTool({
      name: 'io_run',
      arguments: {
        session,
        requestId: requestId(),
        spec: { kind: 'spawn', ...boundSpec },
      },
    });
    expect(unbound.structuredContent).toMatchObject({
      ok: false,
      error: { code: 'CAPABILITY_UNAVAILABLE' },
    });

    // Broker control stays available when the isolated JS kernel is busy.
    const longRun = await call<RunResult>('io_run', {
      session,
      requestId: requestId(),
      spec: {
        kind: 'spawn',
        mode: 'bytes',
        program: process.execPath,
        args: ['-e', 'setTimeout(() => {}, 30000);'],
        deadlineMs: 20_000,
      },
    });
    const busyId = requestId();
    const busy = client.callTool({
      name: 'js',
      arguments: {
        session,
        requestId: busyId,
        code: 'while (true) {}',
        timeout_ms: 10_000,
      },
    });
    const busyObserved = busy.then(
      (reply) => ({ reply }),
      (error: unknown) => ({ error }),
    );
    const runningDeadline = performance.now() + 30_000;
    let jsState: JsStatus | undefined;
    do {
      const reply = await client.callTool({
        name: 'js_status',
        arguments: { session, requestId: busyId },
      });
      const observed =
        reply.structuredContent as unknown as ToolResult<JsStatus>;
      if (observed.ok) jsState = observed.result;
      else expect(observed.error.code).toBe('OPERATION_UNKNOWN');
      if (jsState?.phase === 'running') break;
      await new Promise((resolve) => setTimeout(resolve, 20));
    } while (performance.now() < runningDeadline);
    expect(jsState?.phase).toBe('running');
    const controlStarted = performance.now();
    const live = await call<OperationStatus>('io_status', {
      session,
      operation: longRun.operation.operationId,
    });
    expect(live.terminal).toBeNull();
    const cancelRequestedAt = new Date().toISOString();
    const cancelledOperation = await call<CancelToolResult>('io_cancel', {
      session,
      operation: longRun.operation.operationId,
    });
    const cancelRepliedAt = new Date().toISOString();
    expect(cancelledOperation.acknowledgedAt).toMatch(
      /^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d{3}Z$/,
    );
    expect(
      Date.parse(cancelledOperation.acknowledgedAt),
    ).toBeGreaterThanOrEqual(Date.parse(cancelRequestedAt));
    expect(Date.parse(cancelledOperation.acknowledgedAt)).toBeLessThanOrEqual(
      Date.parse(cancelRepliedAt),
    );
    expect(performance.now() - controlStarted).toBeLessThan(2_000);
    await call('js_cancel', { session, requestId: busyId });
    const busyResult = await busyObserved;
    expect(busyResult).toHaveProperty('reply');
    // JS cancellation resets the session. Cleanup proof stays in admission.
    await expect
      .poll(() => runtime.admission.lookup(longRun.operation.requestId), {
        timeout: 12_000,
      })
      .toMatchObject({
        lifecycleResolvedAt: expect.any(Number),
        reservationsReleased: true,
        lookup: {
          lookupKind: 'operation',
          operation: {
            operationId: longRun.operation.operationId,
            terminal: 'cancelled',
            cleanupComplete: true,
            cleanupCertainty: 'proved',
          },
        },
      });
    await runtime.dispose();
  } catch (error) {
    console.error('Native MCP development failure:', error);
    throw error;
  } finally {
    await client.close();
    await runtime.dispose().catch((error: AggregateError) => {
      console.error('Cleanup causes:', error.errors);
      throw error;
    });
    await runtime.server.close();
    await rm(root, { recursive: true, force: true });
  }
}, 35_000);

interface NativeStageCounts {
  readonly dispatch: number;
  readonly firstByte: number;
}

/**
 * I45 native stage timing: the two worker-measured stages must report through
 * the real MCP diagnostics bundle, and their absence must stay absence. Each
 * assertion is a delta between two readings, so the suite never assumes a
 * starting count.
 */
it('reports native-dispatch and first-byte deltas for real spawns and keeps absence absent', async () => {
  const root = await mkdtemp(path.join(os.tmpdir(), 'native-timing-'));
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
  const client = new Client({ name: 'native-timing-probe', version: '1' });
  const [a, b] = InMemoryTransport.createLinkedPair();
  async function call<T>(
    name: string,
    args: Record<string, unknown>,
  ): Promise<T> {
    const reply = await client.callTool({ name, arguments: args });
    const envelope = reply.structuredContent as unknown as ToolResult<T>;
    expect(envelope).toMatchObject({ ok: true });
    if (!envelope.ok) throw new Error(JSON.stringify(envelope));
    return envelope.result;
  }
  const requestId = () =>
    `r1.${runtime.admission.retryTimestamp()}.${randomBytes(16).toString('hex')}`;
  try {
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
    async function settle(
      operation: string,
      requireOutput: boolean,
    ): Promise<void> {
      const deadline = performance.now() + 20_000;
      for (;;) {
        const waited = await call<WaitResult>('io_wait', {
          session,
          operation,
          maxWaitMs: 100,
        });
        const status = waited.status;
        if (
          status.terminal !== null &&
          status.cleanupComplete &&
          (!requireOutput || status.outputComplete)
        ) {
          return;
        }
        if (performance.now() > deadline) {
          throw new Error(
            `Operation did not settle: ${JSON.stringify(status)}`,
          );
        }
        await new Promise((resolve) => setTimeout(resolve, 20));
      }
    }
    async function spawnAndSettle(
      program: string,
      args: string[],
      requireOutput: boolean,
    ): Promise<void> {
      const started = await call<RunResult>('io_run', {
        session,
        requestId: requestId(),
        spec: {
          kind: 'spawn',
          mode: 'bytes',
          program,
          args,
          output: { capture: 'artifact' },
          deadlineMs: 10_000,
        },
      });
      await settle(started.operation.operationId, requireOutput);
    }
    async function nativeCounts(): Promise<NativeStageCounts> {
      const bundle = await call<DiagnosticBundle>('io_diagnose', {});
      const samples = (stage: string) =>
        bundle.timings.find((row) => row.stage === stage)?.samples ?? 0;
      return {
        dispatch: samples('native-dispatch'),
        firstByte: samples('first-byte'),
      };
    }

    // Session setup launches the kernel child through the same backend, so the
    // first reading is taken only after one real measured spawn.
    await spawnAndSettle(
      process.execPath,
      ['-e', "process.stdout.write('first')"],
      true,
    );
    const outputOne = await nativeCounts();
    await spawnAndSettle(
      process.execPath,
      ['-e', "process.stdout.write('second')"],
      true,
    );
    const outputTwo = await nativeCounts();
    expect(outputTwo.dispatch - outputOne.dispatch).toBe(1);
    expect(outputTwo.firstByte - outputOne.firstByte).toBe(1);

    // A child that produces no output still spawns, and has no first byte.
    await spawnAndSettle(process.execPath, ['-e', 'process.exit(0)'], false);
    const silent = await nativeCounts();
    expect(silent.dispatch - outputTwo.dispatch).toBe(1);
    expect(silent.firstByte - outputTwo.firstByte).toBe(0);

    // A creation that never produced a process contributes no sample at all.
    await expect(
      call<RunResult>('io_run', {
        session,
        requestId: requestId(),
        spec: {
          kind: 'spawn',
          mode: 'bytes',
          program: path.join(root, 'definitely-not-a-program'),
          args: [],
          output: { capture: 'artifact' },
          deadlineMs: 10_000,
        },
      }),
    ).rejects.toBeTruthy();
    const failed = await nativeCounts();
    expect(failed.dispatch - silent.dispatch).toBe(0);
    expect(failed.firstByte - silent.firstByte).toBe(0);

    // A graph counts one first byte and no dispatch sample: the graph ack is
    // `spawn-pipeline-ack`, which carries no native-dispatch interval on either
    // platform, while the graph output loop now publishes its own first byte.
    const beforeGraph = await nativeCounts();
    const graph = await call<RunResult>('io_run', {
      session,
      requestId: requestId(),
      spec: {
        kind: 'pipeline',
        stdin: 'closed',
        completion: 'strict',
        deadlineMs: 20_000,
        stages: [
          {
            program: process.execPath,
            args: ['-e', "process.stdout.write('graph-first')"],
          },
          {
            program: process.execPath,
            args: ['-e', 'process.stdin.pipe(process.stdout)'],
          },
        ],
        output: { capture: 'artifact' },
      },
    });
    await settle(graph.operation.operationId, true);
    const afterGraph = await nativeCounts();
    expect(afterGraph.dispatch - beforeGraph.dispatch).toBe(0);
    expect(afterGraph.firstByte - beforeGraph.firstByte).toBe(1);
  } finally {
    await client.close();
    await runtime.server.close();
    await runtime.dispose().catch(() => undefined);
    await rm(root, { recursive: true, force: true });
  }
}, 40_000);

/**
 * A console child for the terminal regression: it reports readiness and its
 * observed size, switches stdin to raw mode when the console allows it, and
 * echoes every received chunk as hex so the host can prove exact bytes.
 */
const TERMINAL_FIXTURE = `
const ESC = String.fromCharCode(27);
const write = (text) => process.stdout.write(text + '\\n');
write(ESC + '[36mTERMINAL_READY' + ESC + '[0m');
let raw = false;
try {
  if (process.stdin.isTTY) {
    process.stdin.setRawMode(true);
    raw = true;
  }
} catch {}
write('RAW:' + (raw ? '1' : '0'));
let lastCols = -1;
let lastRows = -1;
const report = () => {
  const cols = process.stdout.columns || 0;
  const rows = process.stdout.rows || 0;
  if (cols !== lastCols || rows !== lastRows) {
    lastCols = cols;
    lastRows = rows;
    write('SIZE:' + cols + 'x' + rows);
  }
};
report();
setInterval(report, 40);
process.stdin.on('data', (bytes) => {
  write('INPUT:' + Buffer.from(bytes).toString('hex'));
});
setInterval(() => {}, 1000);
`;

interface TerminalRef {
  readonly streamNumber: number;
  readonly direction: 'in' | 'out';
  readonly kind: string;
}

interface TerminalRefs {
  readonly input: TerminalRef;
  readonly output: TerminalRef;
}

function terminalRefs(status: OperationStatus): TerminalRefs | null {
  const streams = Array.isArray(status.streams) ? status.streams : [];
  const input = streams.find(
    (item) =>
      item.stream?.kind === 'terminal-input' && item.stream.direction === 'in',
  )?.stream;
  const output = streams.find(
    (item) =>
      item.stream?.kind === 'terminal-output' &&
      item.stream.direction === 'out',
  )?.stream;
  if (input === undefined || output === undefined) return null;
  return {
    input: {
      streamNumber: input.streamNumber,
      direction: 'in',
      kind: input.kind,
    },
    output: {
      streamNumber: output.streamNumber,
      direction: 'out',
      kind: output.kind,
    },
  };
}

it('drives a real terminal through MCP on the default product bundle', async () => {
  const root = await mkdtemp(path.join(os.tmpdir(), 'native-terminal-'));
  const fixture = path.join(root, 'terminal-fixture.mjs');
  await writeFile(fixture, TERMINAL_FIXTURE, 'utf8');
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
  const client = new Client({ name: 'native-terminal-probe', version: '1' });
  const [a, b] = InMemoryTransport.createLinkedPair();
  async function call<T>(
    name: string,
    args: Record<string, unknown>,
    timeoutMs?: number,
  ): Promise<T> {
    const reply = await client.callTool(
      { name, arguments: args },
      undefined,
      timeoutMs === undefined
        ? undefined
        : { timeout: timeoutMs, maxTotalTimeout: timeoutMs },
    );
    const envelope = reply.structuredContent as unknown as ToolResult<T>;
    if (!envelope.ok) throw new Error(JSON.stringify(envelope));
    return envelope.result;
  }
  const requestId = () =>
    `r1.${runtime.admission.retryTimestamp()}.${randomBytes(16).toString('hex')}`;
  const sleep = (ms: number) =>
    new Promise((resolve) => setTimeout(resolve, ms));
  async function statusOf(operation: string): Promise<OperationStatus> {
    return call<OperationStatus>('io_status', { session, operation });
  }
  async function waitForRefs(operation: string): Promise<TerminalRefs> {
    const deadline = performance.now() + 20_000;
    for (;;) {
      const refs = terminalRefs(await statusOf(operation));
      if (refs !== null) return refs;
      if (performance.now() > deadline)
        throw new Error('terminal refs never appeared');
      await sleep(25);
    }
  }
  async function readUntil(
    operation: string,
    output: TerminalRef,
    needle: Buffer,
    timeoutMs = 20_000,
  ): Promise<Buffer> {
    const deadline = performance.now() + timeoutMs;
    let cursor = 0;
    const chunks: Buffer[] = [];
    while (performance.now() < deadline) {
      let part: { data: string; encoding: string; cursor: number } | null =
        null;
      try {
        part = await call<{ data: string; encoding: string; cursor: number }>(
          'io_read',
          {
            session,
            selector: {
              operation,
              streamNumber: output.streamNumber,
              direction: 'out',
            },
            cursor,
            maxBytes: 65_536,
            decoder: 'bytes',
          },
        );
      } catch {
        await sleep(50);
        continue;
      }
      const bytes = Buffer.from(part.data, part.encoding as BufferEncoding);
      if (bytes.length > 0) {
        cursor = part.cursor;
        chunks.push(bytes);
        const all = Buffer.concat(chunks);
        if (all.includes(needle)) return all;
      }
      await sleep(30);
    }
    throw new Error(`terminal marker missing: ${needle.toString('utf8')}`);
  }
  let session: ReturnType<typeof sessionHandle> | null = null;
  try {
    await runtime.server.connect(b);
    await client.connect(a);

    const capabilities = await call<CapabilitiesResult>('io_capabilities', {});
    expect(capabilities.terminal.supported).toBe(true);
    expect(capabilities.terminal.detail).toContain('26100');
    expect(capabilities.terminal.detail).toContain('NATIVE_CONSOLE_FAILED');
    expect(capabilities.capabilities.features['io.terminal']).toMatchObject({
      supported: true,
      detail: capabilities.terminal.detail,
    });

    const descriptor = await call<SessionDescriptor>('session_open', {
      requestId: requestId(),
      cwd: root,
    });
    session = sessionHandle(
      descriptor.sessionId,
      descriptor.generation,
      descriptor,
    );

    const ran = await call<RunResult>('io_run', {
      session,
      requestId: requestId(),
      waitMs: 15_000,
      spec: {
        kind: 'spawn',
        program: process.execPath,
        args: [fixture],
        cwd: root,
        env: {},
        stdin: 'pipe',
        mode: 'terminal',
        terminal: { cols: 80, rows: 24 },
        output: { capture: 'artifact' },
        lifetime: 'session',
      },
    });
    const operation = ran.operation.operationId;
    const refs = await waitForRefs(operation);
    expect(refs.input.kind).toBe('terminal-input');
    expect(refs.output.kind).toBe('terminal-output');
    expect(refs.input.streamNumber).not.toBe(refs.output.streamNumber);

    // The fixture writes the ready marker before the geometry line on the same
    // lane, so waiting for the geometry also guarantees the ready marker and
    // cannot stop between two ordered writes.
    const ready = await readUntil(
      operation,
      refs.output,
      Buffer.from('SIZE:80x24'),
    );
    expect(ready.includes(Buffer.from('TERMINAL_READY'))).toBe(true);

    const input = Buffer.from('hello', 'utf8');
    const written = await call<WriteToolResult>('io_write', {
      session,
      selector: {
        operation,
        streamNumber: refs.input.streamNumber,
        direction: 'in',
      },
      writeId: 'terminal-input-1',
      offset: 0,
      data: input.toString('base64'),
      encoding: 'base64',
    });
    expect(written.nextOffset).toBe(input.length);
    await readUntil(
      operation,
      refs.output,
      Buffer.from(`INPUT:${input.toString('hex')}`),
    );

    await call('io_resize', { session, operation, cols: 100, rows: 40 });
    await readUntil(operation, refs.output, Buffer.from('SIZE:100x40'));

    await call('io_close_stdin', {
      session,
      selector: {
        operation,
        streamNumber: refs.input.streamNumber,
        direction: 'in',
      },
      finalOffset: input.length,
    });
    await call('io_stream_close', {
      session,
      target: {
        kind: 'stream',
        selector: {
          operation,
          streamNumber: refs.output.streamNumber,
          direction: 'out',
        },
      },
      drainDeadlineMs: 10_000,
    });

    const deadline = performance.now() + 25_000;
    let final: OperationStatus | null = null;
    for (;;) {
      final = await statusOf(operation);
      if (
        final.terminal !== null &&
        final.cleanupComplete === true &&
        final.cleanupCertainty === 'proved'
      ) {
        break;
      }
      if (performance.now() > deadline) {
        throw new Error(`terminal did not settle: ${JSON.stringify(final)}`);
      }
      await sleep(50);
    }
    expect(final.cleanupCertainty).toBe('proved');
    expect(final.cleanupScope).toBe('job');

    const cleanupBreakdown = (sample: DiagnosticBundle) => {
      const endpointPending =
        sample.coverage?.stuckCleanup?.endpointPending ?? null;
      const workerPending =
        sample.coverage?.stuckCleanup?.workerPending ?? null;
      const operationPending =
        typeof sample.native.cleanupPending === 'number' &&
        typeof endpointPending === 'number' &&
        typeof workerPending === 'number'
          ? sample.native.cleanupPending - endpointPending - workerPending
          : null;
      return {
        operationPending,
        endpointPending,
        workerPending,
        nativePartition: sample.coverage?.nativePartition ?? null,
        nativePartitionReason: sample.coverage?.nativePartitionReason ?? null,
        stuckCleanup: sample.coverage?.stuckCleanup ?? null,
        workers: sample.coverage?.workers ?? null,
      };
    };
    const nativeSample = (sample: DiagnosticBundle) => ({
      workerIncarnation: sample.native.workerIncarnation,
      cleanupScope: sample.native.cleanupScope,
      cleanupPending: sample.native.cleanupPending,
      stuckCleanup: sample.native.stuckCleanup,
    });
    const cleanupSample = (sample: DiagnosticBundle, at: number) => ({
      at,
      native: nativeSample(sample),
      coverage: cleanupBreakdown(sample),
    });
    const cleanupDeadlineMs = 30_000;
    const observationStartedAt = performance.now();
    let latest = await call<DiagnosticBundle>(
      'io_diagnose',
      {},
      cleanupDeadlineMs,
    );
    let firstPendingSample: ReturnType<typeof cleanupSample> | null = null;
    let observationError: string | null = null;
    while (latest.native.cleanupPending !== 0) {
      if (firstPendingSample === null) {
        firstPendingSample = cleanupSample(latest, performance.now());
        console.error(
          `native.cleanupPending first nonzero or undecided sample: ${JSON.stringify(
            {
              operation,
              finalStatus: final,
              firstPendingSample,
            },
          )}`,
        );
      }
      const remainingMs = Math.floor(
        cleanupDeadlineMs - (performance.now() - observationStartedAt),
      );
      if (remainingMs <= 0) break;
      await sleep(Math.min(100, remainingMs));
      const requestRemainingMs = Math.floor(
        cleanupDeadlineMs - (performance.now() - observationStartedAt),
      );
      if (requestRemainingMs <= 0) break;
      try {
        latest = await call<DiagnosticBundle>(
          'io_diagnose',
          {},
          requestRemainingMs,
        );
      } catch (error) {
        observationError = String(error);
        break;
      }
    }
    try {
      expect(latest.native.cleanupPending).toBe(0);
    } catch {
      throw new Error(
        `native.cleanupPending expected zero: ${JSON.stringify({
          operation,
          finalStatus: final,
          firstPendingSample,
          lastSample: cleanupSample(latest, performance.now()),
          zeroObservation: {
            becameZero: latest.native.cleanupPending === 0,
            deadlineMs: cleanupDeadlineMs,
            observedMs: performance.now() - observationStartedAt,
            observationError,
          },
        })}`,
      );
    }
  } finally {
    await client.close();
    // The session kernel keeps the temp root as its cwd until it is disposed.
    await runtime.dispose().catch(() => undefined);
    await runtime.server.close();
    await rm(root, { recursive: true, force: true });
  }
}, 90_000);

it('proves managed shell cleanup after a successful shell run', async () => {
  const root = await mkdtemp(path.join(os.tmpdir(), 'native-shell-cleanup-'));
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
  const client = new Client({ name: 'native-shell-cleanup', version: '1' });
  const [a, b] = InMemoryTransport.createLinkedPair();
  async function call<T>(
    name: string,
    args: Record<string, unknown>,
  ): Promise<T> {
    const reply = await client.callTool({ name, arguments: args });
    const envelope = reply.structuredContent as unknown as ToolResult<T>;
    if (!envelope.ok) throw new Error(JSON.stringify(envelope));
    return envelope.result;
  }
  const id = () =>
    'r1.' +
    runtime.admission.retryTimestamp() +
    '.' +
    randomBytes(16).toString('hex');
  try {
    await runtime.server.connect(b);
    await client.connect(a);
    const capabilities = await call<CapabilitiesResult>('io_capabilities', {});
    const shell = capabilities.capabilities.features['io.shell'];
    expect(shell.supported).toBe(true);
    const detail = shell.supported ? (shell.detail ?? '') : '';
    const engine =
      /^Managed byte-mode shells: (\S+)/.exec(detail)?.[1] ?? 'cmd';
    const descriptor = await call<SessionDescriptor>('session_open', {
      requestId: id(),
      cwd: root,
    });
    const session = sessionHandle(
      descriptor.sessionId,
      descriptor.generation,
      descriptor,
    );
    const spec = {
      engine,
      mode: 'script',
      script: 'echo managed-shell-cleanup',
      output: { capture: 'preview', previewBytes: 4096 },
      lifetime: 'session',
    };
    const shellCode =
      'const spec = ' +
      JSON.stringify(spec) +
      '; const shell = await nodeRepl.io.shell({ requestId: nodeRepl.io.newRequestId(), ...spec }); nodeRepl.write(shell.operationId);';
    // Engine resolution gets a fixed three-second budget of its own, so under a
    // loaded suite the first cell can fail before the engine is ready. Retry
    // only that exact condition, bounded, and assert on the last attempt.
    const resolutionDeadline = performance.now() + 60_000;
    let cell = await call<JsResult>('js', {
      session,
      requestId: id(),
      code: shellCode,
    });
    while (
      cell.terminal !== 'succeeded' &&
      cell.text.includes(
        'shell engine resolution did not finish before its deadline',
      ) &&
      performance.now() < resolutionDeadline
    ) {
      await new Promise((resolve) => setTimeout(resolve, 250));
      cell = await call<JsResult>('js', {
        session,
        requestId: id(),
        code: shellCode,
      });
    }
    expect(cell.terminal).toBe('succeeded');
    const operationId = cell.text.trim();
    const deadline = performance.now() + 15_000;
    let status: OperationStatus | null = null;
    while (performance.now() < deadline) {
      // afterVersion keeps this a real long-poll after the terminal latch;
      // without it io_wait returns at once and this loop never yields to I/O.
      const afterVersion: number | null = status?.version ?? null;
      const waited: WaitResult = await call<WaitResult>('io_wait', {
        session,
        operation: operationId,
        maxWaitMs: 200,
        ...(afterVersion === null ? {} : { afterVersion }),
      });
      status = waited.status;
      if (
        status.terminal === 'succeeded' &&
        status.cleanupComplete &&
        status.cleanupCertainty === 'proved'
      ) {
        break;
      }
    }
    if (status === null) throw new Error('shell operation never settled');
    if (status.cleanupCertainty !== 'proved' || !status.cleanupComplete) {
      throw new Error(
        'shell cleanup facts: ' +
          JSON.stringify({
            terminal: status.terminal,
            cleanupComplete: status.cleanupComplete,
            cleanupCertainty: status.cleanupCertainty,
            cleanupScope: status.cleanupScope,
            secondaryErrors: status.secondaryErrors,
            terminalCause: status.terminalCause,
          }),
      );
    }
    expect(status.terminal).toBe('succeeded');
    expect(status.cleanupCertainty).toBe('proved');
    expect(status.cleanupComplete).toBe(true);
  } finally {
    await client.close();
    await runtime.dispose().catch(() => undefined);
    await runtime.server.close();
    await rm(root, { recursive: true, force: true });
  }
}, 120_000);

it('reports the receipt an in-cell captured operation produced', async () => {
  const root = await mkdtemp(path.join(os.tmpdir(), 'native-cell-artifact-'));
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
  const client = new Client({ name: 'native-cell-artifact', version: '1' });
  const [a, b] = InMemoryTransport.createLinkedPair();
  async function call<T>(
    name: string,
    args: Record<string, unknown>,
  ): Promise<T> {
    const reply = await client.callTool({ name, arguments: args });
    const envelope = reply.structuredContent as unknown as ToolResult<T>;
    if (!envelope.ok) throw new Error(JSON.stringify(envelope));
    return envelope.result;
  }
  const requestId = () =>
    `r1.${runtime.admission.retryTimestamp()}.${randomBytes(16).toString('hex')}`;
  try {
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
    const cell = await call<JsResult>('js', {
      session,
      requestId: requestId(),
      code: `const op = await nodeRepl.io.spawn({
  requestId: nodeRepl.io.newRequestId(),
  program: ${JSON.stringify(process.execPath)},
  args: ['-e', 'process.stdout.write("captured-cell-bytes")'],
  mode: 'bytes',
  output: { capture: 'artifact' },
});
const deadline = Date.now() + 15_000;
let state = await op.status();
while (
  state.artifacts.length === 0 ||
  state.artifacts[0].expiresAt === null
) {
  if (Date.now() > deadline) throw new Error('no finalized capture receipt');
  await new Promise((resolve) => setTimeout(resolve, 20));
  state = await op.status();
}
nodeRepl.write('receipts:' + state.artifacts.length);`,
    });
    expect(cell.terminal).toBe('succeeded');
    expect(cell.operations).toHaveLength(1);
    const [started] = cell.operations;
    if (started === undefined) throw new Error('missing cell operation');
    const status = await call<OperationStatus>('io_status', {
      session,
      operation: started.operationId,
    });
    expect(cell.artifacts).toEqual(status.artifacts);
    expect(cell.artifacts).toHaveLength(1);
    expect(cell.artifacts[0]?.origin).toMatchObject({
      kind: 'operation',
      operationId: started.operationId,
      name: 'stdout',
    });
    expect(cell.artifacts[0]?.byteRange.end).toBeGreaterThan(0);
  } finally {
    await client.close();
    await runtime.dispose().catch(() => undefined);
    await runtime.server.close();
    await rm(root, { recursive: true, force: true });
  }
}, 120_000);
