/**
 * @license
 * Copyright 2025 Qwen
 * SPDX-License-Identifier: Apache-2.0
 */

import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { configDefaults, defineConfig } from 'vitest/config';

const nativeRoot = path.join(
  path.dirname(fileURLToPath(import.meta.url)),
  'dist',
  'native',
);

/**
 * Integration and acceptance-suite collection for `tests/io`.
 *
 * This config is deliberately separate from `vitest.config.ts`: the unit suite
 * discovers only `src/**` and suppresses unhandled errors outside Linux. Both
 * differences are unacceptable for acceptance evidence, so nothing is shared
 * here beyond the package root.
 */
export default defineConfig({
  test: {
    environment: 'node',
    include: ['tests/io/**/*.test.ts'],
    exclude: [
      ...configDefaults.exclude,
      'dist/**',
      // Platform-specific suites are selected by file name so a run never
      // collects a suite it cannot execute, matching the unit config.
      process.platform === 'win32'
        ? '**/*.posix.test.ts'
        : '**/*.win32.test.ts',
    ],
    // The provisioning step the unit config runs: it builds and publishes the
    // native bundle and the separate worker test fixture before collection,
    // and declares the root it provisioned as the development root. The
    // setting is host-independent on purpose: every product target is
    // provisioned, and collection must not vary with the host platform.
    globalSetup: ['src/test-support/native-root.ts'],
    env: { NATIVE_IO_DEVELOPMENT_ROOT: nativeRoot },
    // A collected-but-empty run is a failure, never a vacuous pass.
    passWithNoTests: false,
    // Unhandled rejections and uncaught exceptions must fail the run on every
    // OS. The option is stated explicitly so a future edit cannot reintroduce
    // the upstream platform-conditional suppression unnoticed.
    dangerouslyIgnoreUnhandledErrors: false,
    // Integration cases own real child processes, pipes and CLI sessions.
    testTimeout: 120_000,
    hookTimeout: 120_000,
    teardownTimeout: 30_000,
    // One file per worker keeps OS-level fixtures from racing on paths.
    fileParallelism: false,
  },
});
