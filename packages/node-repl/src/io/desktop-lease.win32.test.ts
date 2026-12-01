/**
 * @license
 * SPDX-License-Identifier: Apache-2.0
 */

/**
 * Real two-process proof for the per-login desktop lease.
 *
 * A second Node process takes the native lock through the shipped addon, this
 * process observes it as busy with that identity, the holder is killed, and the
 * next acquire reports the dead holder instead of a clean desktop. The handoff
 * case proves the record rewrite: the process that dies is the successor named
 * by `desktopLockHandoff`, not the session that acquired the lock.
 */

import { spawn, type ChildProcess } from 'node:child_process';
import fs from 'node:fs';
import path from 'node:path';

import { afterAll, afterEach, describe, expect, it } from 'vitest';

import { DesktopLeaseCoordinator } from './desktop-lease.js';
import {
  loadOwnershipBootstrap,
  type DesktopLockBinding,
} from './native-ownership.js';
import { resolveNativeOwnership } from './native-ownership-loader.js';
import type { CapabilitySet } from './types.js';
import { CAPABILITY_NAMES } from './types.js';

function capabilities(): CapabilitySet {
  const features = {} as CapabilitySet['features'];
  for (const name of CAPABILITY_NAMES)
    features[name] = { supported: false, reason: 'not-implemented' };
  return { features };
}

function provisionedAddonPath(root: string): string {
  const resolution = resolveNativeOwnership({ root });
  if (!resolution.available)
    throw new Error(
      `the Windows desktop lock test needs the provisioned addon: ${
        resolution.reason
      }${resolution.detail === undefined ? '' : `: ${resolution.detail}`}`,
    );
  return resolution.artifact.addonPath;
}

function provisionedDesktopLock(root: string): DesktopLockBinding {
  const loaded = loadOwnershipBootstrap({ root });
  if (!loaded.available)
    throw new Error(
      `the Windows desktop lock test needs a loadable addon: ${
        loaded.reason
      }${loaded.detail === undefined ? '' : `: ${loaded.detail}`}`,
    );
  const binding = loaded.bootstrap.desktopLock;
  if (binding === undefined)
    throw new Error('the provisioned addon exports no desktop lock');
  return binding;
}

const nativeRoot = process.env['NATIVE_IO_DEVELOPMENT_ROOT'];
if (nativeRoot === undefined)
  throw new Error(
    'NATIVE_IO_DEVELOPMENT_ROOT is required; the win32 vitest globalSetup must provision it.',
  );

const addonPath = provisionedAddonPath(nativeRoot);
const desktopLock = provisionedDesktopLock(nativeRoot);

// The lock record root is protected before use and foreign ownership is
// refused, so this proof runs inside a throwaway same-owner tree instead of
// the live machine root. The addon reads the deployment override at every
// acquire, in this process and in the spawned holders alike.
const lockRoot = fs.mkdtempSync(
  path.join(fs.realpathSync(process.env['TEMP'] ?? '.'), 'desktop-lock-test-'),
);
process.env['NODE_REPL_DESKTOP_LOCK_ROOT'] = lockRoot;

const CHILD = `
const addon = require(process.env.NODE_REPL_ADDON);
const acquired = addon.desktopLockAcquire(
  process.env.NODE_REPL_SCOPE,
  'child-session',
  'child-host',
  'child-broker',
  9,
  Date.now(),
  'lease.child',
);
if (!acquired || acquired.ok !== true || acquired.acquired !== true) {
  process.stderr.write('acquire: ' + JSON.stringify(acquired));
  process.exit(3);
}
if (process.env.NODE_REPL_HANDOFF === '1') {
  const handed = addon.desktopLockHandoff(
    'child-successor',
    'child-host',
    'child-broker',
    12,
    'lease.successor',
    Date.now(),
  );
  if (!handed || handed.ok !== true || handed.handedOff !== true) {
    process.stderr.write('handoff: ' + JSON.stringify(handed));
    process.exit(4);
  }
}
process.stdout.write('held\\n');
setInterval(() => {}, 1000);
`;

let child: ChildProcess | null = null;
let scope: string | null = null;

function recordDirectory(name: string): string {
  return path.join(lockRoot, name);
}

async function holder(options: { handoff: boolean }): Promise<ChildProcess> {
  const started = spawn(process.execPath, ['-e', CHILD], {
    env: {
      ...process.env,
      NODE_REPL_ADDON: addonPath,
      NODE_REPL_SCOPE: scope ?? '',
      NODE_REPL_DESKTOP_LOCK_ROOT: lockRoot,
      ...(options.handoff ? { NODE_REPL_HANDOFF: '1' } : {}),
    },
    stdio: ['ignore', 'pipe', 'pipe'],
  });
  child = started;
  let stderr = '';
  started.stderr?.on('data', (chunk: Buffer) => {
    stderr += chunk.toString();
  });
  await new Promise<void>((resolve, reject) => {
    const timer = setTimeout(() => {
      reject(new Error(`the holder did not report held: ${stderr}`));
    }, 20_000);
    let stdout = '';
    started.stdout?.on('data', (chunk: Buffer) => {
      stdout += chunk.toString();
      if (stdout.includes('held\n')) {
        clearTimeout(timer);
        resolve();
      }
    });
    started.once('exit', (code) => {
      clearTimeout(timer);
      reject(
        new Error(`the holder exited early with ${String(code)}: ${stderr}`),
      );
    });
  });
  return started;
}

async function kill(started: ChildProcess): Promise<void> {
  const exited = new Promise<void>((resolve) => {
    started.once('exit', () => resolve());
  });
  started.kill();
  await exited;
  child = null;
}

afterAll(() => {
  delete process.env['NODE_REPL_DESKTOP_LOCK_ROOT'];
  fs.rmSync(lockRoot, { recursive: true, force: true });
});

afterEach(() => {
  if (child !== null) {
    child.kill();
    child = null;
  }
  if (scope !== null) {
    fs.rmSync(recordDirectory(scope), { recursive: true, force: true });
    scope = null;
  }
});

describe('desktop lease across two Windows processes', () => {
  it('reports a killed holder as abandoned with its real identity', async () => {
    const name = `i53-2c-${process.pid}-${Date.now().toString(36)}`;
    scope = name;
    const started = await holder({ handoff: false });
    const observed = desktopLock.status(name);
    const identity = desktopLock.identity?.('');
    if (identity === undefined || identity.ok !== true)
      throw new Error('the addon must report the login and display identity');
    expect(identity.loginSession.length).toBeGreaterThan(0);
    expect(observed).toMatchObject({
      ok: true,
      state: 'held',
      holder: {
        sessionId: 'child-session',
        generation: 9,
        leaseId: 'lease.child',
        state: 'held',
        loginSession: identity.loginSession,
        display: identity.display,
      },
    });
    await kill(started);

    const coordinator = new DesktopLeaseCoordinator({
      hostId: 'host',
      brokerInstance: 'broker',
      now: () => Date.now(),
      capabilities: () => capabilities(),
      lock: desktopLock,
      lockScope: name,
    });
    try {
      const lease = await coordinator.acquire({
        requestId: 'r1',
        caller: { sessionId: 'parent', generation: 1 },
      });
      if (!lease.ok) throw new Error(`expected a lease: ${lease.error.code}`);
      expect(lease.value.epoch).toBe('lock.2');
      expect(desktopLock.identity?.('')).toMatchObject({
        ok: true,
        loginSession: identity.loginSession,
        display: identity.display,
      });
      expect(lease.value.previousHolder).toEqual({
        identity: {
          pid: started.pid,
          hostId: 'child-host',
          brokerInstance: 'child-broker',
          sessionId: 'child-session',
          generation: 9,
          acquiredAt: expect.any(String),
        },
        left: 'abandoned',
        inFlight: 'unknown',
      });
      await coordinator.release({
        leaseId: lease.value.leaseId,
        caller: { sessionId: 'parent', generation: 1 },
      });
    } finally {
      coordinator.dispose();
    }
  });

  it('names the handoff successor, not the acquirer, as the dead holder', async () => {
    const name = `i53-2c-h-${process.pid}-${Date.now().toString(36)}`;
    scope = name;
    const started = await holder({ handoff: true });
    expect(desktopLock.status(name)).toMatchObject({
      ok: true,
      state: 'held',
      holder: { sessionId: 'child-successor', generation: 12 },
    });
    await kill(started);

    const coordinator = new DesktopLeaseCoordinator({
      hostId: 'host',
      brokerInstance: 'broker',
      now: () => Date.now(),
      capabilities: () => capabilities(),
      lock: desktopLock,
      lockScope: name,
    });
    try {
      const lease = await coordinator.acquire({
        requestId: 'r1',
        caller: { sessionId: 'parent', generation: 1 },
      });
      if (!lease.ok) throw new Error(`expected a lease: ${lease.error.code}`);
      expect(lease.value.epoch).toBe('lock.2');
      expect(lease.value.previousHolder).toMatchObject({
        identity: {
          pid: started.pid,
          sessionId: 'child-successor',
          generation: 12,
        },
        left: 'abandoned',
        inFlight: 'unknown',
      });
      await coordinator.release({
        leaseId: lease.value.leaseId,
        caller: { sessionId: 'parent', generation: 1 },
      });
    } finally {
      coordinator.dispose();
    }
  });
});
