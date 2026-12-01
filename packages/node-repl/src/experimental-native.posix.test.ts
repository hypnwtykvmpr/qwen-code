/**
 * Unix (Linux/macOS) provisioned-bundle suite. It mirrors the Windows native
 * suite for the paths that are native-only on Unix: byte spawn exit facts, a
 * strict pipeline, and a real unix-pty terminal through MCP.
 *
 * This suite never skips. Without a provisioned bundle it throws; with one it
 * still fails until the loader's qualified-target gate is opened, because the
 * loader refuses Unix artifacts by design until real host evidence exists.
 * See docs/host-qualification.md.
 */
import { randomBytes } from 'node:crypto';
import { mkdtemp, rm, writeFile } from 'node:fs/promises';
import os from 'node:os';
import path from 'node:path';
import { Client } from '@modelcontextprotocol/sdk/client/index.js';
import { InMemoryTransport } from '@modelcontextprotocol/sdk/inMemory.js';
import { expect, it } from 'vitest';

import { createExperimentalNodeReplMcpServer } from './experimental-server.js';
import type {
  OperationStatus,
  SessionDescriptor,
  StreamRef,
  ToolResult,
} from './io/types.js';
import type {
  ReadToolResult,
  RunResult,
  WaitResult,
  WriteToolResult,
} from './io/operations.js';
import { sessionHandle } from './sessions/registry.js';

const nativeRoot = process.env['NATIVE_IO_DEVELOPMENT_ROOT'];
if (nativeRoot === undefined) {
  throw new Error(
    'NATIVE_IO_DEVELOPMENT_ROOT is required; provision the Unix bundle and export it. This suite never skips.',
  );
}
const bytePath =
  process.env['NATIVE_IO_BYTE_PATH'] === 'node-reference'
    ? 'node-reference'
    : 'rust';

const TERMINAL_FIXTURE = `
const write = (text) => process.stdout.write(text + '\\n');
write('UNIX_PTY_READY');
const report = () =>
  write('SIZE:' + process.stdout.columns + 'x' + process.stdout.rows);
process.on('SIGWINCH', report);
process.stdin.setEncoding('utf8');
let buffer = '';
process.stdin.on('data', (chunk) => {
  buffer += chunk;
  let index;
  while ((index = buffer.indexOf('\\n')) >= 0) {
    const line = buffer.slice(0, index);
    buffer = buffer.slice(index + 1);
    write('IN:' + Buffer.from(line, 'utf8').toString('hex'));
  }
});
report();
setInterval(() => {}, 1000);
`;

async function boot() {
  const root = await mkdtemp(path.join(os.tmpdir(), 'native-posix-'));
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
  const client = new Client({ name: 'native-posix-probe', version: '1' });
  const [a, b] = InMemoryTransport.createLinkedPair();
  const call = async <T>(name: string, args: Record<string, unknown>) => {
    const reply = await client.callTool({ name, arguments: args });
    const envelope = reply.structuredContent as unknown as ToolResult<T>;
    if (!envelope.ok) throw new Error(JSON.stringify(envelope));
    return envelope.result;
  };
  const requestId = () =>
    `r1.${runtime.admission.retryTimestamp()}.${randomBytes(16).toString('hex')}`;
  const sleep = (ms: number) =>
    new Promise((resolve) => setTimeout(resolve, ms));
  await runtime.server.connect(b);
  await client.connect(a);
  return {
    root,
    runtime,
    client,
    call,
    requestId,
    sleep,
    async close() {
      await client.close();
      await runtime.dispose().catch(() => undefined);
      await runtime.server.close();
      await rm(root, { recursive: true, force: true });
    },
  };
}

async function openSession(
  booted: Awaited<ReturnType<typeof boot>>,
): Promise<string> {
  const descriptor = await booted.call<SessionDescriptor>('session_open', {
    requestId: booted.requestId(),
    cwd: booted.root,
  });
  return sessionHandle(descriptor.sessionId, descriptor.generation, descriptor);
}

async function settled(
  booted: Awaited<ReturnType<typeof boot>>,
  session: string,
  operation: string,
): Promise<OperationStatus> {
  const deadline = performance.now() + 20_000;
  let status: OperationStatus | null = null;
  for (;;) {
    const waited = await booted.call<WaitResult>('io_wait', {
      session,
      operation,
      maxWaitMs: 100,
    });
    status = waited.status;
    if (
      status.terminal !== null &&
      status.cleanupComplete &&
      status.outputComplete
    ) {
      return status;
    }
    if (performance.now() > deadline) {
      throw new Error(`operation did not settle: ${JSON.stringify(status)}`);
    }
    await booted.sleep(20);
  }
}

it('reports Unix byte-spawn exit facts, clean and signalled', async () => {
  const booted = await boot();
  try {
    expect(booted.runtime.native.backend).not.toBeNull();
    const session = await openSession(booted);
    const clean = await booted.call<RunResult>('io_run', {
      session,
      requestId: booted.requestId(),
      waitMs: 15_000,
      spec: {
        kind: 'spawn',
        mode: 'bytes',
        program: process.execPath,
        args: ['-e', 'process.stdout.write("unix-ok")'],
        output: { capture: 'artifact' },
        deadlineMs: 15_000,
      },
    });
    const cleanStatus = await settled(
      booted,
      session,
      clean.operation.operationId,
    );
    expect(cleanStatus.terminal).toBe('succeeded');
    expect(cleanStatus.terminalCause).toMatchObject({
      kind: 'exited',
      exitCode: 0,
      signal: null,
    });

    const signalled = await booted.call<RunResult>('io_run', {
      session,
      requestId: booted.requestId(),
      waitMs: 15_000,
      spec: {
        kind: 'spawn',
        mode: 'bytes',
        program: process.execPath,
        args: ['-e', 'process.kill(process.pid, "SIGTERM")'],
        output: { capture: 'artifact' },
        deadlineMs: 15_000,
      },
    });
    const signalStatus = await settled(
      booted,
      session,
      signalled.operation.operationId,
    );
    expect(signalStatus.terminal).toBe('failed');
    expect(signalStatus.terminalCause).toMatchObject({
      kind: 'exited',
      exitCode: null,
      signal: 'SIGTERM',
    });
    expect(
      (signalStatus.terminalCause as { coreDump: boolean | null }).coreDump,
    ).toBe(false);
  } finally {
    await booted.close();
  }
}, 90_000);

it('runs a strict pipeline over the provisioned bundle', async () => {
  const booted = await boot();
  try {
    expect(booted.runtime.native.backend).not.toBeNull();
    const session = await openSession(booted);
    const run = await booted.call<RunResult>('io_run', {
      session,
      requestId: booted.requestId(),
      waitMs: 15_000,
      spec: {
        kind: 'pipeline',
        stages: [
          {
            program: '/bin/sh',
            args: ['-c', 'printf unix-pipeline'],
          },
        ],
        stdin: 'closed',
        completion: 'strict',
        output: { capture: 'artifact' },
        deadlineMs: 15_000,
      },
    });
    const status = await settled(booted, session, run.operation.operationId);
    expect(status.terminal).toBe('succeeded');
    expect(status.cleanupCertainty).toBe('proved');
    const stdout = status.streams.find(
      (stream) => stream.stream.kind === 'process-stdout',
    );
    expect(stdout).toBeDefined();
    const read = await booted.call<ReadToolResult>('io_read', {
      session,
      selector: {
        operation: run.operation.operationId,
        streamNumber: stdout!.stream.streamNumber,
        direction: 'out',
      },
      cursor: 0,
      maxBytes: 65_536,
      decoder: 'bytes',
    });
    expect(Buffer.from(read.data, read.encoding).toString('utf8')).toBe(
      'unix-pipeline',
    );
  } finally {
    await booted.close();
  }
}, 90_000);

interface TerminalRefs {
  input: StreamRef;
  output: StreamRef;
}

function terminalRefs(status: OperationStatus): TerminalRefs | null {
  const input = status.streams.find(
    (item) => item.stream.kind === 'terminal-input',
  )?.stream;
  const output = status.streams.find(
    (item) => item.stream.kind === 'terminal-output',
  )?.stream;
  return input !== undefined && output !== undefined ? { input, output } : null;
}

async function readUntil(
  booted: Awaited<ReturnType<typeof boot>>,
  session: string,
  operation: string,
  output: StreamRef,
  needle: Buffer,
): Promise<Buffer> {
  const deadline = performance.now() + 20_000;
  let cursor = 0;
  const chunks: Buffer[] = [];
  while (performance.now() < deadline) {
    const part = await booted.call<ReadToolResult>('io_read', {
      session,
      selector: {
        operation,
        streamNumber: output.streamNumber,
        direction: 'out',
      },
      cursor,
      maxBytes: 65_536,
      decoder: 'bytes',
    });
    const bytes = Buffer.from(part.data, part.encoding);
    if (bytes.length > 0) {
      cursor = part.cursor;
      chunks.push(bytes);
      const all = Buffer.concat(chunks);
      if (all.includes(needle)) return all;
    }
    await booted.sleep(30);
  }
  throw new Error(`terminal marker missing: ${needle.toString('utf8')}`);
}

it('drives a real unix-pty terminal through MCP', async () => {
  const booted = await boot();
  const fixture = path.join(booted.root, 'terminal-fixture.mjs');
  await writeFile(fixture, TERMINAL_FIXTURE, 'utf8');
  try {
    expect(booted.runtime.native.backend).not.toBeNull();
    const session = await openSession(booted);
    const run = await booted.call<RunResult>('io_run', {
      session,
      requestId: booted.requestId(),
      waitMs: 20_000,
      spec: {
        kind: 'spawn',
        program: process.execPath,
        args: [fixture],
        cwd: booted.root,
        env: {},
        stdin: 'pipe',
        mode: 'terminal',
        terminal: { cols: 80, rows: 24 },
        output: { capture: 'artifact' },
        lifetime: 'session',
        deadlineMs: 20_000,
      },
    });
    const operation = run.operation.operationId;
    const deadline = performance.now() + 20_000;
    let refs: TerminalRefs | null = null;
    while (refs === null) {
      refs = terminalRefs(
        await booted.call<OperationStatus>('io_status', { session, operation }),
      );
      if (performance.now() > deadline) {
        throw new Error('terminal refs never appeared');
      }
      await booted.sleep(25);
    }
    expect(refs.input.streamNumber).not.toBe(refs.output.streamNumber);
    await readUntil(
      booted,
      session,
      operation,
      refs.output,
      Buffer.from('UNIX_PTY_READY'),
    );

    const input = Buffer.from('hi\n', 'utf8');
    const written = await booted.call<WriteToolResult>('io_write', {
      session,
      selector: {
        operation,
        streamNumber: refs.input.streamNumber,
        direction: 'in',
      },
      writeId: 'unix-terminal-input-1',
      offset: 0,
      data: input.toString('base64'),
      encoding: 'base64',
    });
    expect(written.nextOffset).toBe(input.length);
    await readUntil(
      booted,
      session,
      operation,
      refs.output,
      Buffer.from('IN:6869'),
    );

    await booted.call('io_resize', { session, operation, cols: 100, rows: 40 });
    await readUntil(
      booted,
      session,
      operation,
      refs.output,
      Buffer.from('SIZE:100x40'),
    );

    await booted.call('io_close_stdin', {
      session,
      selector: {
        operation,
        streamNumber: refs.input.streamNumber,
        direction: 'in',
      },
      finalOffset: input.length,
    });
    await booted.call('io_stream_close', {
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

    // The output stream was closed above, so its output can never be complete;
    // like the Windows terminal suite, settle on the terminal and the proved
    // cleanup only.
    const closeDeadline = performance.now() + 25_000;
    let final: OperationStatus | null = null;
    for (;;) {
      final = await booted.call<OperationStatus>('io_status', {
        session,
        operation,
      });
      if (
        final.terminal !== null &&
        final.cleanupComplete &&
        final.cleanupCertainty === 'proved'
      ) {
        break;
      }
      if (performance.now() > closeDeadline) {
        throw new Error(`terminal did not settle: ${JSON.stringify(final)}`);
      }
      await booted.sleep(50);
    }
    expect(final.cleanupCertainty).toBe('proved');
    expect(['process-group', 'cgroup']).toContain(final.cleanupScope);
  } finally {
    await booted.close();
  }
}, 120_000);
