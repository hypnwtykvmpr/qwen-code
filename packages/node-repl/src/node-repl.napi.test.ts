/**
 * @license
 * Copyright 2025 Qwen
 * SPDX-License-Identifier: Apache-2.0
 */

import os from 'node:os';
import path from 'node:path';
import fs from 'node:fs';
import { createRequire } from 'node:module';
import { execFile, spawn, type ChildProcess } from 'node:child_process';
import { fileURLToPath } from 'node:url';
import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import { NodeReplKernelManager } from './kernel-manager.js';
import { NodeReplSecurityPolicy } from './security-policy.js';

// #9333 acceptance criterion 6: a neutral fixture must cover N-API (.node)
// package loading. We compile a trivial N-API addon on demand with node-gyp and
// load it through a REPL cell via createRequire(import.meta.url) — the same
// native path the roadmap's Computer Use SDK (cua-driver, N-API) will use.
//
// If a C toolchain / node-gyp is unavailable, the development check fails with
// the build reason; a missing fixture never counts as successful addon loading.

const fixtureDir = fileURLToPath(new URL('./fixtures/napi', import.meta.url));
const windowsTaskkill = process.env['SystemRoot']
  ? path.join(process.env['SystemRoot'], 'System32', 'taskkill.exe')
  : 'taskkill.exe';
let builtAddonPath: string | null = null;
let buildError: string | null = null;
let manager: NodeReplKernelManager | null = null;

function terminateBuild(child: ChildProcess): void {
  if (child.exitCode !== null || child.signalCode !== null) return;
  if (!child.pid) {
    child.kill('SIGKILL');
    return;
  }
  if (process.platform === 'win32') {
    execFile(
      windowsTaskkill,
      ['/f', '/t', '/pid', String(child.pid)],
      { timeout: 5_000, windowsHide: true },
      (error) => {
        if (error) child.kill('SIGKILL');
      },
    );
    return;
  }
  try {
    process.kill(-child.pid, 'SIGKILL');
  } catch {
    child.kill('SIGKILL');
  }
}

function rebuildAddon(nodeGyp: string): Promise<void> {
  return new Promise((resolve, reject) => {
    const child = spawn(process.execPath, [nodeGyp, 'rebuild'], {
      cwd: fixtureDir,
      detached: process.platform !== 'win32',
      windowsHide: true,
      stdio: ['ignore', 'pipe', 'pipe'],
    });
    let stderr = '';
    child.stderr.setEncoding('utf8');
    child.stderr.on('data', (chunk: string) => {
      stderr = `${stderr}${chunk}`.slice(-16_384);
    });
    // MSBuild writes compiler and linker errors to stdout, so both tails
    // must survive for the failure to be diagnosable from CI logs.
    let stdout = '';
    child.stdout.setEncoding('utf8');
    child.stdout.on('data', (chunk: string) => {
      stdout = `${stdout}${chunk}`.slice(-16_384);
    });
    let timedOut = false;
    const timeout = setTimeout(() => {
      timedOut = true;
      terminateBuild(child);
    }, 300_000);
    const outputTails = (): string =>
      [
        stderr.trim() ? `stderr tail: ${stderr.trim()}` : '',
        stdout.trim() ? `stdout tail: ${stdout.trim()}` : '',
      ]
        .filter((section) => section.length > 0)
        .join('; ');
    child.once('error', (error) => {
      clearTimeout(timeout);
      // After expiry the kill itself can fail (taskkill fallback, EPERM);
      // the budget classification still wins, with the kill error as context.
      if (timedOut) {
        const tails = outputTails();
        reject(
          new Error(
            `node-gyp rebuild exceeded the 300s build budget (kill error: ${error.message})${tails ? `: ${tails}` : ''}`,
          ),
        );
        return;
      }
      reject(error);
    });
    child.once('close', (code, signal) => {
      clearTimeout(timeout);
      const sections = outputTails();
      // The budget classification wins over any close outcome: a build that
      // races the kill to completion still consumed more than its budget.
      if (timedOut) {
        reject(
          new Error(
            `node-gyp rebuild exceeded the 300s build budget${sections ? `: ${sections}` : ''}`,
          ),
        );
        return;
      }
      if (code === 0) {
        resolve();
        return;
      }
      const reason = signal ? `signal ${signal}` : `exit ${code ?? 'unknown'}`;
      reject(
        new Error(
          `node-gyp rebuild failed (${reason})${sections ? `: ${sections}` : ''}`,
        ),
      );
    });
  });
}

beforeAll(async () => {
  try {
    const nodeGyp = createRequire(import.meta.url).resolve(
      'node-gyp/bin/node-gyp.js',
    );
    await rebuildAddon(nodeGyp);
    const candidate = path.join(
      fixtureDir,
      'build',
      'Release',
      'napi_fixture.node',
    );
    if (fs.existsSync(candidate)) {
      builtAddonPath = candidate;
    } else {
      buildError = `addon not found at ${path.relative(fixtureDir, candidate)} after build`;
    }
  } catch (error) {
    buildError = error instanceof Error ? error.message : String(error);
  }
}, 330_000);

afterAll(async () => {
  await manager?.dispose();
  // Clean the build output so it isn't left dirtying the tree.
  fs.rmSync(path.join(fixtureDir, 'build'), { recursive: true, force: true });
});

function makeManager(): NodeReplKernelManager {
  manager = new NodeReplKernelManager({
    cwd: process.cwd(),
    homeDir: os.homedir(),
    tmpRootDir: fs.mkdtempSync(path.join(os.tmpdir(), 'qwen-node-repl-napi-')),
    policy: NodeReplSecurityPolicy.default(),
    readableRoots: [process.cwd(), fixtureDir],
  });
  return manager;
}

describe('node_repl N-API loading', () => {
  it('loads a native .node addon via createRequire and calls it', async () => {
    if (!builtAddonPath) {
      process.stderr.write(
        `node-gyp build diagnostics:
${buildError ?? 'build unavailable'}
`,
      );
      throw new Error(
        `N-API development check did not load an addon: ${buildError ?? 'build unavailable'}`,
      );
    }
    const m = makeManager();
    const code = [
      "const { createRequire } = await import('node:module');",
      'const require = createRequire(import.meta.url);',
      `const addon = require(${JSON.stringify(builtAddonPath)});`,
      'nodeRepl.write(String(addon.add(19, 23)));',
    ].join('\n');
    const outcome = await m.exec({ code, timeoutMs: 60_000 });
    expect(outcome.status).toBe('ok');
    const text = outcome.events
      .filter((e) => e.type === 'text')
      .map((e) => (e.type === 'text' ? e.text : ''))
      .join('');
    expect(text.trim()).toBe('42');
  });
});
