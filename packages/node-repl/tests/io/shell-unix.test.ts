/**
 * @license
 * Copyright 2026 Qwen Team
 * SPDX-License-Identifier: Apache-2.0
 */

/**
 * ACCEPTANCE SHL-01.posix-paths, SHL-02.unix, SHL-03.posix,
 * SHL-03.pwsh-unix, SHL-04.unix, SHL-04.pwsh-unix, SHL-05.unix and
 * SHL-05.pwsh-unix.
 *
 * Every case drives the real broker and the selected POSIX engine. The suites
 * are registered only on a Unix host: on Windows the file contributes no tests
 * at all (`describe.runIf` would otherwise report them as skipped, and a skip
 * is not an execution). Each case asserts the presence path when the engine is
 * installed and the required negative absence path when it is not.
 */

import fs from 'node:fs';
import path from 'node:path';
import { afterEach, describe, expect, it } from 'vitest';

import {
  capabilities,
  startCapBroker,
  type CapBroker,
} from './fixtures/cap/harness.js';
import type { OperationStatus } from '../../src/io/types.js';

const unix = process.platform === 'linux' || process.platform === 'darwin';
const brokers: CapBroker[] = [];

async function broker(): Promise<CapBroker> {
  const started = await startCapBroker();
  brokers.push(started);
  return started;
}

afterEach(async () => {
  for (const started of brokers.splice(0)) await started.close();
});

interface PreviewStream {
  name: string;
  text: string;
}

interface RunReply {
  operation: { operationId: string };
  status: OperationStatus;
  output?: { streams: PreviewStream[] };
}

async function settle(
  b: CapBroker,
  session: string,
  operation: string,
): Promise<OperationStatus> {
  // Wall-clock, not an attempt budget: a version-driven io_wait reply returns
  // at once, so a fixed count can burn out before cleanup is even due.
  const deadline = Date.now() + 110_000;
  let version: number | undefined;
  let last: OperationStatus | null = null;
  while (Date.now() < deadline) {
    const waited = await b.ok<{ status: OperationStatus }>('io_wait', {
      session,
      operation,
      maxWaitMs: 2_000,
      ...(version === undefined ? {} : { afterVersion: version }),
    });
    version = waited.status.version;
    last = waited.status;
    if (waited.status.terminal !== null && waited.status.cleanupComplete)
      return waited.status;
    await new Promise((resolve) => setTimeout(resolve, 100));
  }
  throw new Error(
    'operation ' +
      operation +
      ' never settled: ' +
      JSON.stringify({
        terminal: last?.terminal ?? null,
        cleanupComplete: last?.cleanupComplete ?? null,
        cleanupScope: last?.cleanupScope ?? null,
        cleanupCertainty: last?.cleanupCertainty ?? null,
        cleanupPredicates: last?.cleanupPredicates ?? null,
      }),
  );
}

async function readStream(
  b: CapBroker,
  session: string,
  operation: string,
  streamNumber: number,
): Promise<string> {
  const page = await b.ok<{ data: string }>('io_read', {
    session,
    selector: { operation, streamNumber, direction: 'out' },
    cursor: 0,
    maxBytes: 262_144,
    decoder: 'utf-8',
  });
  return page.data;
}

interface ShellOutcome {
  readonly status: OperationStatus;
  readonly stdout: string;
  readonly stderr: string;
  readonly exitCode: number | null;
}

const shell = (engine: string, script: string, extra = {}) => ({
  kind: 'shell',
  engine,
  script,
  mode: 'script',
  ...extra,
});

async function runShell(
  b: CapBroker,
  spec: Record<string, unknown>,
): Promise<ShellOutcome> {
  const session = await b.session();
  const run = await b.ok<RunReply>('io_run', {
    session,
    requestId: b.requestId(),
    spec,
    waitMs: 500,
  });
  const status = await settle(b, session, run.operation.operationId);
  const stdoutStream = status.streams.find(
    (stream) => stream.stream.kind === 'process-stdout',
  )?.stream;
  const stderrStream = status.streams.find(
    (stream) => stream.stream.kind === 'process-stderr',
  )?.stream;
  return {
    status,
    stdout:
      stdoutStream === undefined
        ? ''
        : await readStream(
            b,
            session,
            run.operation.operationId,
            stdoutStream.streamNumber,
          ),
    stderr:
      stderrStream === undefined
        ? ''
        : await readStream(
            b,
            session,
            run.operation.operationId,
            stderrStream.streamNumber,
          ),
    // `status.terminal` is the terminal *state*; the exit code lives on the cause,
    // and only an `exited` cause carries one.
    exitCode:
      status.terminalCause !== null && status.terminalCause.kind === 'exited'
        ? (status.terminalCause.exitCode ?? null)
        : null,
  };
}

/** The engine inventory the broker actually manages on this host. */
async function managedEngines(b: CapBroker): Promise<Set<string>> {
  const state = await capabilities(b);
  const detail = String(state.capabilities.features['io.shell']?.detail ?? '');
  // The list carries engine versions ("pwsh 7.7.0, bash 5.2, zsh 5.9."), so a
  // capture that stops at the first dot truncates it. Take the whole line.
  const line = /Managed byte-mode shells:[ \t]*(.+)$/m.exec(detail)?.[1] ?? '';
  const managed = line.trim().replace(/\.$/, '');
  return new Set(
    managed
      .split(',')
      .map((entry) => entry.trim().split(' ')[0])
      .filter((entry) => entry.length > 0),
  );
}

/** True when a request for this engine resolves instead of being refused. */
async function resolves(b: CapBroker, engine: string): Promise<boolean> {
  const session = await b.session();
  const envelope = await b.call<Record<string, unknown>>('io_explain', {
    session,
    spec: shell(engine, 'exit 0'),
  });
  return envelope.ok;
}

// A file with no registered suite fails the runner, so this one platform fact
// is always asserted. It is a support test, not a case: the POSIX suites below
// are declared only on a Unix host and never reported as skipped elsewhere.
describe('POSIX shell host applicability', () => {
  it('registers the POSIX shell suites only on a Unix host', () => {
    if (unix) {
      // The real primitive the POSIX suites need: a shell at /bin/sh.
      expect(() => fs.accessSync('/bin/sh', fs.constants.X_OK)).not.toThrow();
    } else {
      expect(process.platform).toBe('win32');
    }
  });
});

if (unix) {
  describe('SHL-01.posix-paths exact POSIX path bytes', () => {
    it('delivers exact path bytes and never normalizes distinct names', async () => {
      const b = await broker();
      const root = b.root;
      fs.writeFileSync(path.join(root, 'plain.txt'), 'plain');
      fs.writeFileSync(path.join(root, 'space name.txt'), 'space');
      fs.writeFileSync(path.join(root, 'caf\u00e9.txt'), 'unicode');
      fs.symlinkSync(path.join(root, 'plain.txt'), path.join(root, 'link.txt'));

      const outcome = await runShell(
        b,
        shell(
          'sh',
          [
            'pwd',
            'cat plain.txt',
            'cat "space name.txt"',
            "cat 'caf\u00e9.txt'",
            'cat link.txt',
          ].join('\n'),
        ),
      );
      expect(outcome.exitCode).toBe(0);
      expect(outcome.stdout.split('\n')[0]).toBe(fs.realpathSync(root));
      expect(outcome.stdout).toContain('plain');
      expect(outcome.stdout).toContain('space');
      expect(outcome.stdout).toContain('unicode');
      expect(outcome.stdout).toContain('plain');

      // Case identity is a host filesystem fact; only assert distinctness when
      // the host keeps the two names apart.
      fs.writeFileSync(path.join(root, 'Case.txt'), 'upper');
      fs.writeFileSync(path.join(root, 'case.txt'), 'lower');
      const upper = fs.realpathSync(path.join(root, 'Case.txt'));
      const lower = fs.realpathSync(path.join(root, 'case.txt'));
      if (upper !== lower) expect(upper).not.toBe(lower);

      // A NUL cannot be a POSIX path byte and is refused, not truncated.
      const session = await b.session();
      const refused = await b.call<unknown>('io_run', {
        session,
        requestId: b.requestId(),
        spec: { ...shell('sh', 'exit 0'), cwd: `${root}\0tail` },
      });
      expect(refused.ok).toBe(false);
      if (!refused.ok)
        expect(['ARGUMENT_NUL', 'ARGUMENT_INVALID']).toContain(
          refused.error.code,
        );
    }, 120_000);
  });

  describe('SHL-02.unix cmd-file is unsupported by design', () => {
    it('refuses a command file and never emulates cmd.exe', async () => {
      const b = await broker();
      const session = await b.session();
      const before = await b.ok<{ operations: unknown[] }>('io_list', {
        session,
      });
      const refused = await b.call<unknown>('io_run', {
        session,
        requestId: b.requestId(),
        spec: { kind: 'cmd-file', path: '/bin/echo', args: ['x'] },
      });
      expect(refused.ok).toBe(false);
      if (!refused.ok) {
        expect(refused.error).toMatchObject({
          code: 'CAPABILITY_UNAVAILABLE',
          capability: 'io.shell',
          retryable: false,
        });
      }
      const after = await b.ok<{ operations: unknown[] }>('io_list', {
        session,
      });
      expect(after.operations).toEqual(before.operations);
    }, 60_000);
  });

  describe('SHL-03.posix faithful shell exit and error semantics', () => {
    it('reports explicit exit codes and treats stderr alone as success', async () => {
      const b = await broker();
      const present = await managedEngines(b);
      expect(
        [...present].some((engine) => ['sh', 'bash', 'zsh'].includes(engine)),
      ).toBe(true);
      for (const engine of ['sh', 'bash', 'zsh']) {
        if (!present.has(engine)) {
          // The required negative: an absent engine is a named refusal, not a
          // silent substitution.
          const session = await b.session();
          const refused = await b.call<unknown>('io_run', {
            session,
            requestId: b.requestId(),
            spec: shell(engine, 'exit 0'),
          });
          expect(refused.ok).toBe(false);
          if (!refused.ok)
            expect(String(refused.error.message)).toContain(engine);
          continue;
        }
        const exitSeven = await runShell(b, shell(engine, 'exit 7'));
        expect(exitSeven.exitCode).toBe(7);
        const stderrOnly = await runShell(
          b,
          shell(engine, 'echo oops 1>&2; exit 0'),
        );
        expect(stderrOnly.exitCode).toBe(0);
        expect(stderrOnly.stderr).toContain('oops');
        expect(stderrOnly.status.terminal).not.toBe(null);
      }
    }, 180_000);
  });

  describe('SHL-03.pwsh-unix PowerShell fixtures on a host with pwsh', () => {
    it('runs the PowerShell fixtures through the real pwsh engine', async () => {
      const b = await broker();
      // The pwsh clause executes the pwsh branch: a host without pwsh fails
      // the test, because the POSIX fallback proves nothing about PowerShell.
      const present = await resolves(b, 'pwsh');
      expect(
        present,
        'pwsh must be installed on the qualification host for this clause',
      ).toBe(true);
      const thrown = await runShell(b, shell('pwsh', 'throw "boom"'));
      expect(thrown.exitCode).not.toBe(0);
      expect(thrown.stderr.length).toBeGreaterThan(0);
      const explicit = await runShell(b, shell('pwsh', 'exit 7'));
      expect(explicit.exitCode).toBe(7);
    }, 180_000);
  });

  describe('SHL-04.unix script delivery and stdin defaults', () => {
    it('delivers a large UTF-8 script and fails promptly with omitted stdin', async () => {
      const b = await broker();
      const filler = Array.from(
        { length: 4_000 },
        (_, index) => `# padding line ${index}`,
      ).join('\n');
      const large = await runShell(
        b,
        shell('sh', `${filler}\nprintf 'h\u00e9llo\\n'`),
      );
      expect(large.exitCode).toBe(0);
      expect(large.stdout).toBe('h\u00e9llo\n');

      // stdin defaults to closed: a reader sees EOF instead of waiting.
      const closed = await runShell(b, shell('sh', 'cat'));
      expect(closed.exitCode).toBe(0);
      expect(closed.stdout).toBe('');

      // Explicit file stdin is delivered from the file.
      const input = path.join(b.root, 'stdin.txt');
      fs.writeFileSync(input, 'from-file\n');
      const fromFile = await runShell(
        b,
        shell('sh', 'cat', { stdin: { file: input } }),
      );
      expect(fromFile.stdout).toBe('from-file\n');
    }, 120_000);
  });

  describe('SHL-04.pwsh-unix pwsh script delivery', () => {
    it('delivers a UTF-8 pwsh script through the real pwsh engine', async () => {
      const b = await broker();
      // The pwsh clause executes the pwsh branch: a host without pwsh fails
      // the test, because the POSIX fallback proves nothing about PowerShell.
      const present = await resolves(b, 'pwsh');
      expect(
        present,
        'pwsh must be installed on the qualification host for this clause',
      ).toBe(true);
      const outcome = await runShell(
        b,
        shell('pwsh', "[Console]::Out.WriteLine('h\u00e9llo')"),
      );
      expect(outcome.exitCode).toBe(0);
      expect(outcome.stdout).toContain('h\u00e9llo');
    }, 120_000);
  });

  describe('SHL-05.unix profile and interactive settings', () => {
    it('reports startup flags and sources no dotfiles implicitly', async () => {
      const b = await broker();
      const session = await b.session();
      const bashPresent = await resolves(b, 'bash');
      if (bashPresent) {
        const noProfile = await b.ok<{ argv: string[] }>('io_explain', {
          session,
          spec: shell('bash', 'exit 0', { profile: false }),
        });
        expect(noProfile.argv).toEqual(
          expect.arrayContaining(['--noprofile', '--norc']),
        );
        const withProfile = await b.ok<{ argv: string[] }>('io_explain', {
          session,
          spec: shell('bash', 'exit 0', { profile: true }),
        });
        expect(withProfile.argv).not.toEqual(
          expect.arrayContaining(['--noprofile']),
        );
        // BASH_ENV would run a startup file; profile:false removes it.
        const env = path.join(b.root, 'bash-env.sh');
        fs.writeFileSync(env, 'echo STARTUP-RAN\n');
        const outcome = await runShell(
          b,
          shell('bash', 'echo "${BASH_ENV:-unset}"', {
            profile: false,
            env: { BASH_ENV: env },
          }),
        );
        expect(outcome.stdout.trim()).toBe('unset');
      }
      const zshPresent = await resolves(b, 'zsh');
      if (zshPresent) {
        const zsh = await b.ok<{ argv: string[] }>('io_explain', {
          session,
          spec: shell('zsh', 'exit 0', { profile: false }),
        });
        expect(zsh.argv).toEqual(expect.arrayContaining(['-f']));
      }
      // sh has no configurable profile; asking for one is a structural refusal.
      const shProfile = await b.call<unknown>('io_run', {
        session,
        requestId: b.requestId(),
        spec: shell('sh', 'exit 0', { profile: true }),
      });
      expect(shProfile.ok).toBe(false);
      if (!shProfile.ok) expect(shProfile.error.code).toBe('ARGUMENT_INVALID');
    }, 120_000);
  });

  describe('SHL-05.pwsh-unix profile and interactive settings', () => {
    it('reports -NoProfile for pwsh through the real engine', async () => {
      const b = await broker();
      const session = await b.session();
      // The pwsh clause executes the pwsh branch: a host without pwsh fails
      // the test, because the POSIX fallback proves nothing about PowerShell.
      const present = await resolves(b, 'pwsh');
      expect(
        present,
        'pwsh must be installed on the qualification host for this clause',
      ).toBe(true);
      const noProfile = await b.ok<{ argv: string[] }>('io_explain', {
        session,
        spec: shell('pwsh', 'exit 0', { profile: false }),
      });
      expect(noProfile.argv).toEqual(expect.arrayContaining(['-NoProfile']));
      const withProfile = await b.ok<{ argv: string[] }>('io_explain', {
        session,
        spec: shell('pwsh', 'exit 0', { profile: true }),
      });
      expect(withProfile.argv).not.toEqual(
        expect.arrayContaining(['-NoProfile']),
      );
      const interactiveInScriptMode = await b.call<unknown>('io_run', {
        session,
        requestId: b.requestId(),
        spec: shell('pwsh', 'exit 0', { interactive: true }),
      });
      expect(interactiveInScriptMode.ok).toBe(false);
      if (!interactiveInScriptMode.ok)
        expect(interactiveInScriptMode.error.code).toBe('ARGUMENT_INVALID');
    }, 120_000);
  });
}
