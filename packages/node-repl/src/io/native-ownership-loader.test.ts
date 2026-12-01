/**
 * @license
 * SPDX-License-Identifier: Apache-2.0
 */
import { createHash } from 'node:crypto';
import { mkdtempSync, mkdirSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import path from 'node:path';
import { afterEach, expect, it, vi } from 'vitest';
import { resolveNativeOwnership } from './native-ownership-loader.js';

const roots: string[] = [];

afterEach(() => {
  vi.unstubAllEnvs();
  for (const root of roots.splice(0)) {
    rmSync(root, { recursive: true, force: true });
  }
});

function sha256(text: string): string {
  return createHash('sha256').update(text).digest('hex');
}

function artifactDirectory(
  target: string,
  files: Record<string, string>,
  arch = 'x64',
): { root: string; base: string; manifestPath: string } {
  const base = mkdtempSync(path.join(tmpdir(), 'native-io-gate-'));
  roots.push(base);
  const root = path.join(base, 'native');
  const directory = path.join(root, `${target}-${arch}`);
  mkdirSync(directory, { recursive: true });
  for (const [name, contents] of Object.entries(files)) {
    writeFileSync(path.join(directory, name), contents);
  }
  return {
    root,
    base,
    manifestPath: path.join(directory, 'native-io.manifest.json'),
  };
}

function manifest(fields: {
  target: string;
  workerFile: string;
  runtime: Record<string, string>;
  runtimeAssets?: Array<{ file: string; sha256: string }>;
  arch?: string;
}): Record<string, unknown> {
  return {
    target: fields.target,
    arch: fields.arch ?? 'x64',
    nodeApiFloor: 8,
    buildVersion: '1.0.0',
    protocolVersion: '1.0',
    addon: { file: 'ownership.node', sha256: sha256('addon') },
    worker: {
      file: fields.workerFile,
      sha256: sha256('worker'),
      kind: 'native-worker',
    },
    runtime: fields.runtime,
    ...(fields.runtimeAssets === undefined
      ? {}
      : { runtimeAssets: fields.runtimeAssets }),
  };
}

it('admits a complete linux x64 artifact as development-unqualified', () => {
  const { root, manifestPath } = artifactDirectory('linux', {
    'ownership.node': 'addon',
    'node-repl-io-worker': 'worker',
  });
  writeFileSync(
    manifestPath,
    JSON.stringify(
      manifest({
        target: 'linux',
        workerFile: 'node-repl-io-worker',
        runtime: { libc: 'glibc-2.24' },
      }),
    ),
  );
  const resolution = resolveNativeOwnership({
    root,
    platform: 'linux',
    arch: 'x64',
  });
  expect(resolution.available).toBe(true);
  if (resolution.available) {
    expect(resolution.artifact.qualification).toBe('development-unqualified');
  }
});

function unixBundle(target: 'linux' | 'darwin'): string {
  const { root, manifestPath } = artifactDirectory(target, {
    'ownership.node': 'addon',
    'node-repl-io-worker': 'worker',
  });
  writeFileSync(
    manifestPath,
    JSON.stringify(
      manifest({
        target,
        workerFile: 'node-repl-io-worker',
        runtime: { libc: target === 'linux' ? 'glibc-2.35' : 'libSystem' },
      }),
    ),
  );
  return root;
}

it.each([
  { target: 'darwin' as const, arch: 'x64' as const },
  { target: 'linux' as const, arch: 'arm64' as const },
])(
  'refuses an installed $target $arch bundle even while another development root is declared',
  ({ target, arch }) => {
    const root = targetBundle(target, arch);
    vi.stubEnv(
      'NATIVE_IO_DEVELOPMENT_ROOT',
      path.join(root, '..', 'elsewhere'),
    );
    expect(resolveNativeOwnership({ root, platform: target, arch })).toEqual({
      available: false,
      reason: 'unsupported-platform',
      detail: `${target}-${arch} has no native ownership bootstrap`,
    });
  },
);

it.each(['linux', 'darwin'] as const)(
  'loads a %s bundle from the declared development root as development-unqualified',
  (target) => {
    const root = unixBundle(target);
    vi.stubEnv('NATIVE_IO_DEVELOPMENT_ROOT', root);
    const resolution = resolveNativeOwnership({
      root,
      platform: target,
      arch: 'x64',
    });
    expect(resolution.available).toBe(true);
    if (resolution.available) {
      expect(resolution.artifact.qualification).toBe('development-unqualified');
      expect(path.basename(resolution.artifact.workerPath)).toBe(
        'node-repl-io-worker',
      );
    }
  },
);

it('reports an installed macOS arm64 bundle as qualified without a development root', () => {
  const { root, manifestPath } = artifactDirectory(
    'darwin',
    { 'ownership.node': 'addon', 'node-repl-io-worker': 'worker' },
    'arm64',
  );
  writeFileSync(
    manifestPath,
    JSON.stringify(
      manifest({
        target: 'darwin',
        arch: 'arm64',
        workerFile: 'node-repl-io-worker',
        runtime: { libc: 'libSystem' },
      }),
    ),
  );
  vi.stubEnv('NATIVE_IO_DEVELOPMENT_ROOT', '');
  const resolution = resolveNativeOwnership({
    root,
    platform: 'darwin',
    arch: 'arm64',
  });
  expect(resolution).toMatchObject({
    available: true,
    artifact: { qualification: 'qualified' },
  });
});

it('admits no other unqualified target from the development root', () => {
  const root = unixBundle('linux');
  vi.stubEnv('NATIVE_IO_DEVELOPMENT_ROOT', root);
  expect(
    resolveNativeOwnership({ root, platform: 'freebsd', arch: 'x64' }),
  ).toMatchObject({ available: false, reason: 'unsupported-platform' });
});

it('reports a Windows bundle as qualified with or without a development root', () => {
  const { root, manifestPath } = artifactDirectory('win32', {
    'ownership.node': 'addon',
    'worker.exe': 'worker',
  });
  writeFileSync(
    manifestPath,
    JSON.stringify(
      manifest({
        target: 'win32',
        workerFile: 'worker.exe',
        runtime: { msvc: 'dynamic' },
      }),
    ),
  );
  for (const declared of ['', root]) {
    vi.stubEnv('NATIVE_IO_DEVELOPMENT_ROOT', declared);
    const resolution = resolveNativeOwnership({
      root,
      platform: 'win32',
      arch: 'x64',
    });
    expect(resolution).toMatchObject({
      available: true,
      artifact: { qualification: 'qualified' },
    });
  }
});

it('resolves a provisioned Windows artifact pair', () => {
  const { root, manifestPath } = artifactDirectory('win32', {
    'ownership.node': 'addon',
    'worker.exe': 'worker',
  });
  writeFileSync(
    manifestPath,
    JSON.stringify(
      manifest({
        target: 'win32',
        workerFile: 'worker.exe',
        runtime: { msvc: 'dynamic' },
      }),
    ),
  );
  const resolution = resolveNativeOwnership({
    root,
    platform: 'win32',
    arch: 'x64',
  });
  expect(resolution.available).toBe(true);
  if (resolution.available) {
    expect(path.basename(resolution.artifact.addonPath)).toBe('ownership.node');
    expect(path.basename(resolution.artifact.workerPath)).toBe('worker.exe');
  }
});

it('still requires the Windows worker executable suffix', () => {
  const { root, manifestPath } = artifactDirectory('win32', {
    'ownership.node': 'addon',
    worker: 'worker',
  });
  writeFileSync(
    manifestPath,
    JSON.stringify(
      manifest({
        target: 'win32',
        workerFile: 'worker',
        runtime: { msvc: 'dynamic' },
      }),
    ),
  );
  expect(
    resolveNativeOwnership({ root, platform: 'win32', arch: 'x64' }),
  ).toEqual({
    available: false,
    reason: 'manifest-invalid',
    detail: manifestPath,
  });
});

it('still requires the MSVC runtime block on Windows', () => {
  const { root, manifestPath } = artifactDirectory('win32', {
    'ownership.node': 'addon',
    'worker.exe': 'worker',
  });
  writeFileSync(
    manifestPath,
    JSON.stringify(
      manifest({
        target: 'win32',
        workerFile: 'worker.exe',
        runtime: { libc: 'glibc-2.24' },
      }),
    ),
  );
  expect(
    resolveNativeOwnership({ root, platform: 'win32', arch: 'x64' }),
  ).toEqual({
    available: false,
    reason: 'manifest-invalid',
    detail: manifestPath,
  });
});

function windowsFixture(files: Record<string, string>) {
  const fixture = artifactDirectory('win32', {
    'ownership.node': 'addon',
    'worker.exe': 'worker',
    ...files,
  });
  return fixture;
}

function writeManifest(
  manifestPath: string,
  runtimeAssets?: Array<{ file: string; sha256: string }>,
): void {
  writeFileSync(
    manifestPath,
    JSON.stringify(
      manifest({
        target: 'win32',
        workerFile: 'worker.exe',
        runtime: { msvc: 'dynamic' },
        ...(runtimeAssets === undefined ? {} : { runtimeAssets }),
      }),
    ),
  );
}

function writeRuntimeAsset(base: string, name: string, contents: string): void {
  const directory = path.join(base, 'runtime');
  mkdirSync(directory, { recursive: true });
  writeFileSync(path.join(directory, name), contents);
}

it('verifies runtime asset digests when the manifest lists them', () => {
  const { root, base, manifestPath } = windowsFixture({});
  writeRuntimeAsset(base, 'kernel.mjs', 'kernel');
  writeManifest(manifestPath, [
    { file: 'runtime/kernel.mjs', sha256: sha256('kernel') },
  ]);
  expect(
    resolveNativeOwnership({ root, platform: 'win32', arch: 'x64' }).available,
  ).toBe(true);
});

it('refuses a runtime asset whose digest does not match', () => {
  const { root, base, manifestPath } = windowsFixture({});
  writeRuntimeAsset(base, 'kernel.mjs', 'tampered');
  writeManifest(manifestPath, [
    { file: 'runtime/kernel.mjs', sha256: sha256('kernel') },
  ]);
  expect(
    resolveNativeOwnership({ root, platform: 'win32', arch: 'x64' }),
  ).toEqual({
    available: false,
    reason: 'checksum-mismatch',
    detail: path.join(base, 'runtime', 'kernel.mjs'),
  });
});

it('refuses a runtime asset outside the runtime directory', () => {
  const { root, manifestPath } = windowsFixture({});
  writeManifest(manifestPath, [
    { file: '../outside.mjs', sha256: sha256('kernel') },
  ]);
  expect(
    resolveNativeOwnership({ root, platform: 'win32', arch: 'x64' }),
  ).toEqual({
    available: false,
    reason: 'manifest-invalid',
    detail: manifestPath,
  });
});

it('refuses duplicate runtime asset entries', () => {
  const { root, manifestPath } = windowsFixture({});
  writeManifest(manifestPath, [
    { file: 'runtime/kernel.mjs', sha256: sha256('kernel') },
    { file: 'runtime/kernel.mjs', sha256: sha256('kernel') },
  ]);
  expect(
    resolveNativeOwnership({ root, platform: 'win32', arch: 'x64' }),
  ).toEqual({
    available: false,
    reason: 'manifest-invalid',
    detail: manifestPath,
  });
});

function targetBundle(
  target: 'win32' | 'linux' | 'darwin',
  arch: 'x64' | 'arm64',
): string {
  const windows = target === 'win32';
  const workerFile = windows ? 'worker.exe' : 'node-repl-io-worker';
  const { root, manifestPath } = artifactDirectory(
    target,
    {
      'ownership.node': 'addon',
      [workerFile]: 'worker',
    },
    arch,
  );
  writeFileSync(
    manifestPath,
    JSON.stringify(
      manifest({
        target,
        arch,
        workerFile,
        runtime: windows
          ? { msvc: 'dynamic' }
          : { libc: target === 'linux' ? 'glibc-2.35' : 'libSystem' },
      }),
    ),
  );
  return root;
}

it('applies the exact platform-architecture qualification matrix', () => {
  const cases: Array<{
    target: 'win32' | 'linux' | 'darwin';
    arch: 'x64' | 'arm64';
    developmentRoot: boolean;
    expected: 'qualified' | 'development-unqualified' | 'unsupported-platform';
  }> = [
    {
      target: 'win32',
      arch: 'x64',
      developmentRoot: false,
      expected: 'qualified',
    },
    {
      target: 'darwin',
      arch: 'arm64',
      developmentRoot: false,
      expected: 'qualified',
    },
    {
      target: 'darwin',
      arch: 'arm64',
      developmentRoot: true,
      expected: 'qualified',
    },
    {
      target: 'win32',
      arch: 'arm64',
      developmentRoot: false,
      expected: 'development-unqualified',
    },
    {
      target: 'linux',
      arch: 'x64',
      developmentRoot: false,
      expected: 'development-unqualified',
    },
    {
      target: 'win32',
      arch: 'arm64',
      developmentRoot: true,
      expected: 'development-unqualified',
    },
    {
      target: 'linux',
      arch: 'x64',
      developmentRoot: true,
      expected: 'development-unqualified',
    },
    {
      target: 'darwin',
      arch: 'x64',
      developmentRoot: false,
      expected: 'unsupported-platform',
    },
    {
      target: 'linux',
      arch: 'arm64',
      developmentRoot: false,
      expected: 'unsupported-platform',
    },
    {
      target: 'darwin',
      arch: 'x64',
      developmentRoot: true,
      expected: 'development-unqualified',
    },
    {
      target: 'linux',
      arch: 'arm64',
      developmentRoot: true,
      expected: 'development-unqualified',
    },
  ];
  for (const entry of cases) {
    const root = targetBundle(entry.target, entry.arch);
    vi.stubEnv('NATIVE_IO_DEVELOPMENT_ROOT', entry.developmentRoot ? root : '');
    const resolution = resolveNativeOwnership({
      root,
      platform: entry.target,
      arch: entry.arch,
    });
    if (entry.expected === 'unsupported-platform') {
      expect(resolution, `${entry.target}-${entry.arch}`).toMatchObject({
        available: false,
        reason: 'unsupported-platform',
      });
    } else {
      expect(resolution.available, `${entry.target}-${entry.arch}`).toBe(true);
      if (resolution.available) {
        expect(resolution.artifact.qualification).toBe(entry.expected);
      }
    }
  }
});
