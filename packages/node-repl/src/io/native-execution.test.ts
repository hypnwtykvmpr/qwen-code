/**
 * @license
 * SPDX-License-Identifier: Apache-2.0
 */
import { afterEach, expect, it, vi } from 'vitest';
import {
  loadOwnershipBootstrap,
  type OwnershipBootstrap,
} from './native-ownership.js';
import { createNativeExecution } from './native-execution.js';

vi.mock('./native-ownership.js', () => ({ loadOwnershipBootstrap: vi.fn() }));
afterEach(() => vi.clearAllMocks());

function bootstrap(terminal: boolean): OwnershipBootstrap {
  const unexpected = (): never => {
    throw new Error('Capability observation performed native work.');
  };
  return {
    kind: 'native',
    build: {
      version: '1.0.0',
      target: 'win32',
      arch: 'x64',
      targetTriple: 'x86_64-pc-windows-msvc',
      nodeApiFloor: 8,
    },
    manifest: {
      target: 'win32',
      arch: 'x64',
      nodeApiFloor: 8,
      buildVersion: '1.0.0',
      protocolVersion: '1',
      addon: { file: 'ownership.node', sha256: 'a'.repeat(64) },
      worker: {
        file: 'worker.exe',
        sha256: 'b'.repeat(64),
        kind: 'native-worker',
        bytePaths: ['rust', 'node-reference'],
        ...(terminal ? { terminalProtocol: 1 } : {}),
      },
      runtime: { msvc: 'static' },
    },
    workerPath: 'worker.exe',
    claim: unexpected,
    start: unexpected,
    revoke: unexpected,
    snapshot: unexpected,
    close: unexpected,
    subscribe: unexpected,
    stats: unexpected,
    monotonicMillis: unexpected,
  };
}

it('forwards the exact terminal version through the rust router without starting a worker', () => {
  vi.mocked(loadOwnershipBootstrap).mockReturnValue({
    available: true,
    bootstrap: bootstrap(true),
  });
  const runtime = createNativeExecution({ maxWorkers: 1 });
  expect(runtime.backend?.capabilities().terminalProtocol).toBe(1);
  expect(runtime.backend?.diagnosticNativeWorkers()).toEqual({
    available: true,
    value: [],
  });
});

it('does not infer terminal support from a product byte worker or the reference path', () => {
  vi.mocked(loadOwnershipBootstrap).mockReturnValue({
    available: true,
    bootstrap: bootstrap(false),
  });
  expect(
    createNativeExecution({ maxWorkers: 1 }).backend?.capabilities(),
  ).not.toHaveProperty('terminalProtocol');
  vi.mocked(loadOwnershipBootstrap).mockReturnValue({
    available: true,
    bootstrap: bootstrap(true),
  });
  expect(
    createNativeExecution({
      maxWorkers: 1,
      bytePath: 'node-reference',
    }).backend?.capabilities(),
  ).not.toHaveProperty('terminalProtocol');
});

it('keeps missing artifacts and non-product workers unavailable', () => {
  vi.mocked(loadOwnershipBootstrap).mockReturnValue({
    available: false,
    reason: 'artifact-missing',
  });
  expect(createNativeExecution({ maxWorkers: 1 }).backend).toBeNull();
  const fixture = bootstrap(true);
  fixture.manifest.worker.kind = 'fixture';
  vi.mocked(loadOwnershipBootstrap).mockReturnValue({
    available: true,
    bootstrap: fixture,
  });
  expect(createNativeExecution({ maxWorkers: 1 }).backend).toBeNull();
});

it('labels an installed development-unqualified bootstrap without claiming a development root', () => {
  const fixture: OwnershipBootstrap = {
    ...bootstrap(false),
    qualification: 'development-unqualified',
    build: {
      ...bootstrap(false).build,
      target: 'linux',
      arch: 'x64',
      targetTriple: 'x86_64-unknown-linux-gnu',
    },
    manifest: {
      ...bootstrap(false).manifest,
      target: 'linux',
      arch: 'x64',
      runtime: { libc: 'glibc-2.35' },
    },
  };
  vi.mocked(loadOwnershipBootstrap).mockReturnValue({
    available: true,
    bootstrap: fixture,
  });
  const detail = createNativeExecution({
    maxWorkers: 1,
  }).backend?.capabilities().detail;
  expect(detail).toContain('development-unqualified');
  expect(detail).toContain('linux-x64');
  expect(detail).not.toContain('development root');
  expect(detail).not.toContain('NATIVE_IO_DEVELOPMENT_ROOT');
});
