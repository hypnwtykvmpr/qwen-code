/**
 * @license
 * Copyright 2026 Qwen Team
 * SPDX-License-Identifier: Apache-2.0
 */

/**
 * ACCEPTANCE CAP-04 and CAP-05.
 *
 * CAP-04: bounded line/JSONL iteration and a literal wait-for-output are
 * deferred v1.1 helpers, absent from the schema and the bridge, while graceful
 * upgrade drain is required v1 support and works through the real tools.
 * CAP-05: io_explain resolves a plan without executing it, reports unsupported
 * combinations before admission, and io_capabilities reports only what was
 * probed on this host.
 */

import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { afterEach, describe, expect, it } from 'vitest';
import {
  capabilities,
  explain,
  inventory,
  startCapBroker,
  type CapBroker,
} from './fixtures/cap/harness.js';
import {
  CAPABILITY_NAMES,
  ERROR_CODES,
  type IoSpec,
  type JsResult,
  type OperationStatus,
} from '../../src/io/types.js';

const here = path.dirname(fileURLToPath(import.meta.url));
const packageRoot = path.resolve(here, '..', '..');

const brokers: CapBroker[] = [];
const scratch: string[] = [];
function track(broker: CapBroker): CapBroker {
  brokers.push(broker);
  return broker;
}
afterEach(async () => {
  for (const broker of brokers.splice(0)) await broker.close();
  for (const directory of scratch.splice(0))
    fs.rmSync(directory, { recursive: true, force: true });
});

/**
 * Deferred v1.1 helpers: bounded line/JSONL iteration and literal
 * wait-for-output. The negative test is mandatory.
 */
const DEFERRED_HELPER =
  /(?:^|[^a-z])(?:lines?|jsonl|read[_-]?lines|wait[_-]?for[_-]?output)(?:[^a-z]|$)/i;

function sourceFiles(directory: string, out: string[] = []): string[] {
  for (const entry of fs.readdirSync(directory, { withFileTypes: true })) {
    const full = path.join(directory, entry.name);
    if (entry.isDirectory()) sourceFiles(full, out);
    else if (entry.name.endsWith('.ts') && !entry.name.endsWith('.test.ts'))
      out.push(full);
  }
  return out;
}

describe('CAP-04.deferred v1.1 helpers are absent, never emulated', () => {
  it('keeps every deferred helper out of the tool schemas and the bridge', async () => {
    const broker = track(await startCapBroker({ native: false }));
    expect(broker.tools.filter((name) => DEFERRED_HELPER.test(name))).toEqual(
      [],
    );
    // The state/byte-change poll is present and is not the deferred helper.
    expect(broker.tools).toEqual(
      expect.arrayContaining(['io_read', 'io_wait', 'io_status']),
    );

    const listed = await broker.client.listTools();
    for (const tool of listed.tools) {
      const schema = tool.inputSchema as {
        properties?: Record<string, unknown>;
        required?: readonly string[];
      };
      const properties = Object.keys(schema.properties ?? {});
      expect(properties.filter((name) => DEFERRED_HELPER.test(name))).toEqual(
        [],
      );
      expect(
        (schema.required ?? []).filter((name) => DEFERRED_HELPER.test(name)),
      ).toEqual([]);
    }

    const names = await broker
      .ok<JsResult>('js', {
        session: await broker.session(),
        requestId: broker.requestId(),
        code: `const names = [];
for (const target of [nodeRepl, nodeRepl.io, nodeRepl.desktop])
  for (const key of Object.getOwnPropertyNames(target)) names.push(key);
nodeRepl.write('RESULT ' + JSON.stringify({ names }));`,
      })
      .then((result) => {
        const marker = /RESULT (\{[^\n]*\})/.exec(result.text)?.[1];
        if (marker === undefined) throw new Error('the cell printed no marker');
        return JSON.parse(String(marker)) as { names: string[] };
      });
    expect(names.names.filter((name) => DEFERRED_HELPER.test(name))).toEqual(
      [],
    );
    // The bridge surface is real: both namespaces are enumerated above.
    expect(names.names).toEqual(expect.arrayContaining(['io', 'desktop']));
  });

  it('declares the deferred code without any v1 producer', () => {
    expect(ERROR_CODES).toContain('NOT_IMPLEMENTED_DEFERRED');
    const mentioners = sourceFiles(path.join(packageRoot, 'src')).filter(
      (file) =>
        fs.readFileSync(file, 'utf8').includes('NOT_IMPLEMENTED_DEFERRED'),
    );
    // Only the canonical code list declares it; nothing produces it.
    expect(mentioners).toEqual([
      path.join(packageRoot, 'src', 'io', 'types.ts'),
    ]);
    // The product chose the "absent from the schema" branch of the clause, so
    // no code path returns the deferred error in v1.
    expect(mentioners.length).toBe(1);
  });
});

describe('CAP-04.drain graceful upgrade drain is required v1 support', () => {
  it('exposes the drain controls as implemented v1 tools', async () => {
    const broker = track(await startCapBroker({ native: false }));
    expect(
      broker.tools.filter((name) => name.startsWith('drain_')).sort(),
    ).toEqual([
      'drain_abort',
      'drain_begin',
      'drain_finish',
      'drain_resume',
      'drain_status',
    ]);
  });

  it('retains a drain decision, reads it back, aborts it and reopens admission', async () => {
    const broker = track(await startCapBroker({ native: false }));
    const requestId = broker.requestId();
    const begun = await broker.ok<Record<string, unknown>>('drain_begin', {
      requestId,
      deadlineMs: 60_000,
      onDeadline: 'abort',
    });
    const drainId = String(begun['drainId']);
    expect(drainId).toMatch(/^drain\./);
    expect(begun['state']).toBe('stopped');
    expect(begun['admission']).toBe('stopped');
    expect(begun['committed']).toBe('none');

    // The decision is durable and recoverable by its original request ID.
    const lookup = await broker.ok<Record<string, unknown>>('io_lookup', {
      requestId,
    });
    expect(lookup['lookupKind']).toBe('drain');

    const status = await broker.ok<Record<string, unknown>>('drain_status', {
      drainId,
    });
    expect(status['drainId']).toBe(drainId);
    expect(status['state']).toBe('stopped');
    expect(status['cleanup']).toMatchObject({ complete: true, pending: [] });

    const aborted = await broker.ok<Record<string, unknown>>('drain_abort', {
      drainId,
    });
    expect(aborted['state']).toBe('aborted');
    expect(aborted['committed']).toBe('abort');

    const resumed = await broker.ok<Record<string, unknown>>('drain_resume', {
      drainId,
    });
    expect(resumed['admission']).toBe('open');
    // None of the controls reports the deferred error.
    for (const result of [begun, status, aborted, resumed])
      expect(result).not.toMatchObject({ code: 'NOT_IMPLEMENTED_DEFERRED' });
  });
});

describe('CAP-05.1 io_explain preflight without execution', () => {
  it('resolves the executable, argv, cwd, budgets, backend and cleanup scope', async () => {
    const broker = track(await startCapBroker());
    const before = await inventory(broker);
    const program = process.execPath;
    const args = ['-e', 'process.exit(0)'];
    const plan = await explain(broker, {
      kind: 'spawn',
      program,
      args,
      mode: 'bytes',
    } as IoSpec);

    expect(plan['kind']).toBe('spawn');
    expect(plan['program']).toBe(program);
    expect(fs.existsSync(String(plan['program']))).toBe(true);
    expect(plan['argv']).toEqual(args);
    expect(plan['cwd']).toBe(broker.root);
    expect(plan['argvParser']).toBe(
      process.platform === 'win32' ? 'crt' : 'direct-exec',
    );
    expect(plan['engine']).toBeNull();
    expect(plan['profile']).toBeNull();
    expect(plan['backend']).toMatchObject({
      native: 'rust',
      cleanupScope: process.platform === 'win32' ? 'job' : 'process-group',
    });
    expect(plan['budgets']).toMatchObject({
      deadlineAt: null,
      capture: 'auto',
    });

    // Side-effect count is zero: no operation, endpoint or artifact exists.
    const after = await inventory(broker);
    expect(after.operations).toEqual(before.operations);
    expect(after.endpoints).toEqual(before.endpoints);
    const artifacts = await broker.ok<{ artifacts: unknown[] }>(
      'io_artifact_list',
      {},
    );
    expect(artifacts.artifacts).toEqual([]);
  });

  it('reports the cwd it was given rather than the path a link resolves to', async () => {
    // A macOS temp directory is /var/folders/..., which resolves to
    // /private/var/folders/.... The named path is the session identity, so the
    // plan and the descriptor echo the caller's path: the case pins that with a
    // link instead of the platform's own symlink, so it runs on every target.
    const base = fs.mkdtempSync(path.join(os.tmpdir(), 'io-explain-link-'));
    scratch.push(base);
    const target = path.join(base, 'real');
    fs.mkdirSync(target);
    const named = path.join(base, 'named');
    if (process.platform === 'win32') fs.symlinkSync(target, named, 'junction');
    else fs.symlinkSync(target, named);
    const broker = track(await startCapBroker({ root: named }));
    const spec = {
      kind: 'spawn',
      program: process.execPath,
      args: ['-e', 'process.exit(0)'],
      mode: 'bytes',
    };
    const plan = await explain(broker, spec as IoSpec);
    expect(plan['cwd']).toBe(named);

    const started = await broker.ok<{ operation: { operationId: string } }>(
      'io_run',
      {
        session: await broker.session(),
        requestId: broker.requestId(),
        spec,
        waitMs: 5_000,
      },
    );
    const operation = started.operation.operationId;
    const deadline = performance.now() + 30_000;
    let described = await broker.ok<OperationStatus>('io_status', {
      session: await broker.session(),
      operation,
    });
    while (described.terminal === null && performance.now() < deadline) {
      await new Promise((resolve) => setTimeout(resolve, 20));
      described = await broker.ok<OperationStatus>('io_status', {
        session: await broker.session(),
        operation,
      });
    }
    expect(described.terminal).not.toBeNull();
    expect(described.resolved.cwd).toBe(named);
  });

  it('resolves the specifically requested engine without executing it', async () => {
    const broker = track(await startCapBroker());
    const state = await capabilities(broker);
    const engine = state.defaultShell?.engine;
    expect(engine).toBeDefined();
    const before = await inventory(broker);
    const plan = await explain(broker, {
      kind: 'shell',
      engine: engine!,
      script: 'echo hi',
      mode: 'script',
    } as unknown as IoSpec);
    // The requested engine is resolved, not substituted by another one.
    expect(plan['kind']).toBe('shell');
    expect(String(plan['program']).toLowerCase()).toContain(String(engine));
    const after = await inventory(broker);
    expect(after.operations).toEqual(before.operations);
    expect(after.endpoints).toEqual(before.endpoints);
    const artifacts = await broker.ok<{ artifacts: unknown[] }>(
      'io_artifact_list',
      {},
    );
    expect(artifacts.artifacts).toEqual([]);
  });

  it('reports unsupported combinations before admission', async () => {
    const broker = track(await startCapBroker());
    const before = await inventory(broker);

    const badMode = await broker.refused('io_explain', {
      session: await broker.session(),
      spec: {
        kind: 'pipeline',
        stages: [{ program: 'cmd.exe', mode: 'terminal' }],
        stdin: 'closed',
        completion: 'strict',
      },
    });
    expect(badMode.code).toBe('ARGUMENT_INVALID');
    expect(badMode['phase']).toBe('admission');

    const missing = await broker.refused('io_explain', {
      session: await broker.session(),
      spec: {
        kind: 'spawn',
        program: 'no-such-binary-for-cap-05',
        mode: 'bytes',
      },
    });
    expect(missing.code).toBe('PROGRAM_NOT_FOUND');
    expect(missing['certainty']).toBe('proved');

    const after = await inventory(broker);
    expect(after.operations).toEqual(before.operations);
    expect(after.endpoints).toEqual(before.endpoints);
  });

  it('reports the probed engine inventory and never claims an untested feature', async () => {
    const broker = track(await startCapBroker());
    const state = await capabilities(broker);
    const shell = state.capabilities.features['io.shell']!;
    expect(typeof shell.detail).toBe('string');
    if (shell.supported) {
      // Support is only reported for a probed, managed engine, and the detail
      // names it with the ShellSpec identifiers plus its version.
      expect(shell.detail).toMatch(
        /Managed byte-mode shells: (pwsh|windows-powershell|cmd|bash|zsh|sh) \d/,
      );
      expect(state.defaultShell).not.toBeNull();
      expect(
        String(shell.detail).startsWith(
          `Managed byte-mode shells: ${state.defaultShell!.engine} `,
        ),
      ).toBe(true);
    } else {
      expect(shell.reason).toBe('not-implemented');
    }
    // Every reported capability states the basis of its claim: a supported
    // one names what was probed, an unsupported one names a reason. No entry
    // rests on a library being installed.
    for (const [name, featureState] of Object.entries(
      state.capabilities.features,
    )) {
      expect(CAPABILITY_NAMES).toContain(name);
      if (featureState.supported) {
        expect(typeof featureState.detail, name).toBe('string');
        expect(String(featureState.detail).length, name).toBeGreaterThan(0);
      } else {
        expect(typeof featureState['reason'], name).toBe('string');
      }
    }
    // The inventory is human-readable at its public read site; no enumeration
    // tool is declared for it.
    expect(broker.tools).not.toContain('io_shell_engines');
    for (const name of broker.tools)
      expect(name).not.toMatch(/shell_engines|list_shells/);
  });

  it('describes an empty engine set explicitly when nothing is installed', async () => {
    const broker = track(
      await startCapBroker({
        native: false,
        envBaseline: { Path: '' },
      }),
    );
    const shell = (await capabilities(broker)).capabilities.features[
      'io.shell'
    ]!;
    expect(shell.supported).toBe(false);
    expect(shell.detail).toMatch(/\(none\)/);
    // The empty detail is readable, not a machine enum.
    expect(shell.detail).toMatch(/Observed installed engines/);
  });
});
