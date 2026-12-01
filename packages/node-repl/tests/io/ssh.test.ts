/**
 * @license
 * Copyright 2026 Qwen Team
 * SPDX-License-Identifier: Apache-2.0
 */

/**
 * ACCEPTANCE PTY-05.1: redirected-SSH hang regression.
 *
 * The original defect was a capture that never returned when ssh's output was
 * redirected: ssh, or a child it left behind, kept the output handle open, or
 * the reader stopped draining while it waited for the exit. Every case here
 * drives the real broker with the provisioned native bundle and gives the
 * operation an explicit deadline, so a regression shows as a bounded
 * `timed_out` with the captured state, never as an indefinite wait:
 *
 * - local PTY variants (no ssh): a detached child holding the terminal, a large
 *   output that must be drained while the command waits to exit, and a real
 *   hang that must end as a bounded timeout with the output captured so far;
 * - remote variants through a real ssh endpoint (see
 *   fixtures/ssh-regression/endpoint.ts): a remote command that leaves a
 *   redirected child running, a remote child that holds stdout, a large remote
 *   output, and a remote hang, in bytes mode and under the local PTY;
 * - binary exactness stays outside the PTY: a binary payload round-trips
 *   through ssh in bytes mode and is compared by digest.
 *
 * A missing endpoint is a failure that names what is missing, never a skip.
 */

import { afterAll, afterEach, beforeAll, describe, expect, it } from 'vitest';

import type { CapBroker } from './fixtures/cap/harness.js';
import {
  BrokerPool,
  closeStdin,
  readAll,
  realNow,
  run,
  seededPayload,
  selectorOf,
  settled,
  sha256,
  streamOf,
  waitFor,
  waitWritable,
  writeAll,
} from './fixtures/byt/harness.js';
import {
  SSH_TARGET_VARIABLE,
  provisionEndpoint,
  remoteCommand,
  type EndpointResult,
  type SshEndpoint,
} from './fixtures/ssh-regression/endpoint.js';
import type { IoSpec, OperationStatus } from '../../src/io/types.js';

const pool = new BrokerPool();
let provisioned: EndpointResult = {
  endpoint: null,
  problems: ['the endpoint was never provisioned'],
};

beforeAll(async () => {
  try {
    provisioned = await provisionEndpoint();
  } catch (error) {
    provisioned = {
      endpoint: null,
      problems: [
        `provisioning threw: ${(error as Error).stack ?? String(error)}`,
      ],
    };
  }
}, 120_000);

afterAll(async () => {
  await provisioned.endpoint?.close();
});

afterEach(async () => {
  await pool.closeAll();
});

/** The endpoint, or a loud failure naming every missing piece. */
function endpoint(): SshEndpoint {
  const found = provisioned.endpoint;
  if (found === null)
    throw new Error(
      `PTY-05.1 needs an ssh endpoint and none is available. Provide an sshd ` +
        `binary (with ssh and ssh-keygen) that can serve the current user on ` +
        `127.0.0.1, or set ${SSH_TARGET_VARIABLE} to a destination reachable ` +
        `with non-interactive key authentication and a POSIX shell. ` +
        `Problems: ${provisioned.problems.join(' | ')}`,
    );
  return found;
}

interface Bounded {
  readonly status: OperationStatus;
  readonly elapsedMs: number;
  readonly output: Buffer;
  readonly operation: string;
}

const outputKind = (spec: IoSpec): 'terminal-output' | 'process-stdout' =>
  (spec as { mode?: string }).mode === 'terminal'
    ? 'terminal-output'
    : 'process-stdout';

/**
 * Runs `spec` with the deadline `boundMs` and waits, bounded by real time,
 * until it settles; returns the terminal status, the real elapsed time from
 * admission and every retained output byte.
 */
async function runBounded(
  b: CapBroker,
  spec: IoSpec,
  boundMs: number,
): Promise<Bounded> {
  const begun = realNow();
  const started = await run(b, { ...spec, deadlineMs: boundMs } as IoSpec);
  const operation = started.operation.operationId;
  const status = await waitFor(
    b,
    operation,
    settled,
    `operation settled within its ${boundMs} ms deadline`,
    boundMs + 30_000,
  );
  const elapsedMs = realNow() - begun;
  const output = (
    await readAll(b, selectorOf(operation, streamOf(status, outputKind(spec))))
  ).bytes;
  return { status, elapsedMs, output, operation };
}

function terminalSpawn(args: string[]): IoSpec {
  return {
    kind: 'spawn',
    program: process.execPath,
    args,
    mode: 'terminal',
  } as IoSpec;
}

function sshSpec(
  ep: SshEndpoint,
  command: string,
  mode: 'bytes' | 'terminal',
  stdin?: 'pipe' | 'closed',
): IoSpec {
  return {
    kind: 'spawn',
    program: ep.ssh,
    args: [...ep.clientArgs, command],
    mode,
    ...(stdin === undefined ? {} : { stdin }),
  } as IoSpec;
}

function exitCodeOf(status: OperationStatus): number | null {
  const cause = status.terminalCause;
  return cause?.kind === 'exited' ? cause.exitCode : null;
}

function describeRun(run: Bounded): string {
  return `terminal ${String(run.status.terminal)} cause ${JSON.stringify(
    run.status.terminalCause,
  )} after ${Math.round(run.elapsedMs)} ms; captured ${JSON.stringify(
    run.output.toString('utf8').slice(-400),
  )}`;
}

/** A token unique to one case, so stale output can never satisfy it. */
const token = (label: string): string =>
  `pty05-${label}-${Math.random().toString(36).slice(2, 10)}`;

describe('PTY-05.1 Redirected-SSH hang regression', () => {
  it('PTY-05.1 provisions a key-authenticated ssh endpoint (own loopback sshd first, NODE_REPL_IO_SSH_TARGET second)', () => {
    const ep = endpoint();
    expect(['self-provisioned', 'env-target']).toContain(ep.kind);
    expect(['posix', 'cmd', 'powershell']).toContain(ep.shell);
    // An environment target is only the fallback when the own daemon failed.
    if (ep.kind === 'env-target')
      expect(provisioned.problems.length).toBeGreaterThan(0);
  });

  it('PTY-05.1 local PTY: a terminal command whose detached child keeps the terminal open completes within its bound with output and exit status', async () => {
    const b = await pool.start();
    const marker = token('pty-root');
    const result = await runBounded(
      b,
      terminalSpawn([
        '-e',
        [
          "const {spawn}=require('child_process');",
          `spawn(process.execPath,['-e',"setTimeout(()=>process.stdout.write('pty-late'),1500);setTimeout(()=>{},3000)"],{stdio:['ignore','inherit','inherit'],detached:true,windowsHide:true}).unref();`,
          `process.stdout.write(${JSON.stringify(marker)});`,
        ].join(''),
      ]),
      30_000,
    );
    const detail = describeRun(result);
    expect(result.status.terminal, detail).toBe('succeeded');
    expect(exitCodeOf(result.status), detail).toBe(0);
    expect(result.elapsedMs, detail).toBeLessThan(30_000);
    expect(result.output.toString('utf8'), detail).toContain(marker);
    // Terminal output is combined screen text, never claimed byte-exact.
    expect(streamOf(result.status, 'terminal-output')?.stream.media).toBe(
      'terminal',
    );
  }, 90_000);

  it('PTY-05.1 local PTY: output is drained while the command waits to exit', async () => {
    const b = await pool.start();
    const marker = token('pty-drained');
    // Far more than any terminal or pipe buffer: the child can only reach its
    // exit if the reader keeps draining while it waits for that exit.
    const result = await runBounded(
      b,
      terminalSpawn([
        '-e',
        [
          "const fs=require('fs');",
          "for(let i=0;i<8192;i++)fs.writeSync(1,'line '+i+' '+'x'.repeat(56)+'\\n');",
          `fs.writeSync(1,${JSON.stringify(marker)}+'\\n');`,
        ].join(''),
      ]),
      60_000,
    );
    const detail = describeRun(result);
    expect(result.status.terminal, detail).toBe('succeeded');
    expect(exitCodeOf(result.status), detail).toBe(0);
    expect(result.output.toString('utf8'), detail).toContain(marker);
  }, 120_000);

  it('PTY-05.1 local PTY hang path: a terminal command that never exits ends as a bounded timeout with the output captured so far', async () => {
    const b = await pool.start();
    const marker = token('pty-hang');
    const bound = 3_000;
    const result = await runBounded(
      b,
      terminalSpawn([
        '-e',
        `process.stdout.write(${JSON.stringify(marker)});setInterval(()=>{},1000);`,
      ]),
      bound,
    );
    const detail = describeRun(result);
    expect(result.status.terminal, detail).toBe('timed_out');
    expect(result.status.terminalCause?.kind, detail).toBe('deadline');
    expect(result.elapsedMs, detail).toBeGreaterThanOrEqual(bound - 50);
    expect(result.elapsedMs, detail).toBeLessThan(bound + 30_000);
    expect(result.output.toString('utf8'), detail).toContain(marker);
  }, 90_000);

  it('PTY-05.1 redirected ssh: a remote command that leaves a redirected child running completes in bytes mode with output and exit status', async () => {
    const ep = endpoint();
    const b = await pool.start();
    const marker = token('ssh-redirected');
    // The remote child outlives the client by far: completion before it ends
    // proves the capture does not wait on a redirected descendant.
    const result = await runBounded(
      b,
      sshSpec(ep, remoteCommand(ep, 'redirected', marker, 25_000, 7), 'bytes'),
      30_000,
    );
    const detail = describeRun(result);
    expect(result.status.terminal, detail).toBe('failed');
    expect(exitCodeOf(result.status), detail).toBe(7);
    expect(result.elapsedMs, detail).toBeLessThan(20_000);
    expect(result.output.toString('utf8'), detail).toContain(marker);
  }, 90_000);

  it('PTY-05.1 redirected ssh under the local PTY completes with output and exit status', async () => {
    const ep = endpoint();
    const b = await pool.start();
    const marker = token('ssh-pty');
    const result = await runBounded(
      b,
      sshSpec(
        ep,
        remoteCommand(ep, 'redirected', marker, 25_000, 5),
        'terminal',
      ),
      30_000,
    );
    const detail = describeRun(result);
    expect(result.status.terminal, detail).toBe('failed');
    expect(exitCodeOf(result.status), detail).toBe(5);
    expect(result.elapsedMs, detail).toBeLessThan(20_000);
    expect(result.output.toString('utf8'), detail).toContain(marker);
    expect(streamOf(result.status, 'terminal-output')?.stream.media).toBe(
      'terminal',
    );
  }, 90_000);

  it('PTY-05.1 ssh with a remote child holding stdout completes within its bound and keeps the output drained while waiting', async () => {
    const ep = endpoint();
    const b = await pool.start();
    const marker = token('ssh-holder');
    const result = await runBounded(
      b,
      sshSpec(ep, remoteCommand(ep, 'holder', marker, 3_000), 'bytes'),
      30_000,
    );
    const detail = describeRun(result);
    const text = result.output.toString('utf8');
    expect(result.status.terminal, detail).toBe('succeeded');
    expect(exitCodeOf(result.status), detail).toBe(0);
    expect(result.elapsedMs, detail).toBeLessThan(30_000);
    expect(text, detail).toContain(`${marker}-root`);
    if (ep.shell === 'posix') {
      // OpenSSH on a POSIX host keeps the channel open while the remote child
      // holds stdout: the capture waits for it and keeps what it wrote.
      expect(text, detail).toContain(`${marker}-late`);
      expect(result.elapsedMs, detail).toBeGreaterThanOrEqual(2_500);
    }
    if (text.includes(`${marker}-late`))
      expect(text.indexOf(`${marker}-root`)).toBeLessThan(
        text.indexOf(`${marker}-late`),
      );
  }, 90_000);

  it('PTY-05.1 ssh drains a large remote output while waiting for exit', async () => {
    const ep = endpoint();
    const b = await pool.start();
    const marker = token('ssh-flood');
    const bytes = 4 * 1_048_576;
    const result = await runBounded(
      b,
      sshSpec(ep, remoteCommand(ep, 'flood', bytes, marker), 'bytes'),
      60_000,
    );
    const detail = `${describeRun(result)}; ${result.output.length} bytes`;
    expect(result.status.terminal, detail).toBe('succeeded');
    expect(exitCodeOf(result.status), detail).toBe(0);
    expect(result.output.length, detail).toBe(bytes + marker.length + 1);
    expect(
      result.output.subarray(0, bytes).every((byte) => byte === 0x78),
    ).toBe(true);
    expect(result.output.subarray(bytes).toString('utf8')).toBe(`${marker}\n`);
  }, 120_000);

  it('PTY-05.1 ssh hang path in bytes mode ends as a bounded timeout with the output captured so far', async () => {
    const ep = endpoint();
    const b = await pool.start();
    const marker = token('ssh-hang');
    const bound = 5_000;
    const result = await runBounded(
      b,
      sshSpec(ep, remoteCommand(ep, 'hang', marker, 20_000), 'bytes'),
      bound,
    );
    const detail = describeRun(result);
    expect(result.status.terminal, detail).toBe('timed_out');
    expect(result.status.terminalCause?.kind, detail).toBe('deadline');
    expect(result.elapsedMs, detail).toBeGreaterThanOrEqual(bound - 50);
    expect(result.elapsedMs, detail).toBeLessThan(bound + 30_000);
    expect(result.output.toString('utf8'), detail).toContain(marker);
  }, 90_000);

  it('PTY-05.1 ssh hang path under the local PTY ends as a bounded timeout with the output captured so far', async () => {
    const ep = endpoint();
    const b = await pool.start();
    const marker = token('ssh-pty-hang');
    const bound = 5_000;
    const result = await runBounded(
      b,
      sshSpec(ep, remoteCommand(ep, 'hang', marker, 20_000), 'terminal'),
      bound,
    );
    const detail = describeRun(result);
    expect(result.status.terminal, detail).toBe('timed_out');
    expect(result.status.terminalCause?.kind, detail).toBe('deadline');
    expect(result.elapsedMs, detail).toBeGreaterThanOrEqual(bound - 50);
    expect(result.elapsedMs, detail).toBeLessThan(bound + 30_000);
    expect(result.output.toString('utf8'), detail).toContain(marker);
  }, 90_000);

  it('PTY-05.1 keeps binary payloads outside the PTY: a binary payload crosses ssh exactly in bytes mode', async () => {
    const ep = endpoint();
    const b = await pool.start();
    const seed = 0x5053_5905;
    const payload = seededPayload(262_144 + 4_099, seed);
    const begun = realNow();
    // A POSIX endpoint echoes the payload back through `cat`, so it crosses
    // ssh in both directions. Win32-OpenSSH hands a non-POSIX shell's stdin
    // over incompletely (a plain ssh client without the broker stalls the same
    // way), so there the remote fixture emits the same seeded payload instead.
    const roundTrip = ep.shell === 'posix';
    const command = roundTrip
      ? remoteCommand(ep, 'cat')
      : remoteCommand(ep, 'emit', payload.length, seed);
    const started = await run(b, {
      ...sshSpec(ep, command, 'bytes', roundTrip ? 'pipe' : 'closed'),
      deadlineMs: 60_000,
    } as IoSpec);
    const operation = started.operation.operationId;
    if (roundTrip) {
      const { stdin } = await waitWritable(b, operation);
      const end = await writeAll(b, stdin, payload, 'pty05-binary', 65_536);
      expect(end).toBe(payload.byteLength);
      const closed = await closeStdin(b, stdin, end);
      expect(closed.ok, JSON.stringify(closed)).toBe(true);
    }
    const done = await waitFor(
      b,
      operation,
      settled,
      'binary transfer settled',
      90_000,
    );
    const elapsedMs = realNow() - begun;
    const stdout = streamOf(done, 'process-stdout');
    // Exactness is claimed only on the byte stream, never on terminal media.
    expect(stdout?.stream.media).toBe('bytes');
    expect(streamOf(done, 'terminal-output')).toBeUndefined();
    const out = await readAll(b, selectorOf(operation, stdout));
    const detail = `terminal ${String(done.terminal)} cause ${JSON.stringify(
      done.terminalCause,
    )} after ${Math.round(elapsedMs)} ms; ${out.bytes.length} of ${payload.length} bytes`;
    expect(done.terminal, detail).toBe('succeeded');
    expect(exitCodeOf(done), detail).toBe(0);
    expect(out.bytes.length, detail).toBe(payload.length);
    expect(sha256(out.bytes), detail).toBe(sha256(payload));
  }, 120_000);
});
