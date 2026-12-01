/**
 * @license
 * Copyright 2025 Qwen
 * SPDX-License-Identifier: Apache-2.0
 */

import { configDefaults, defineConfig } from 'vitest/config';

/**
 * Acceptance collection for `tests/io-probe`, the hostile broker/lease probes.
 *
 * The settings mirror `vitest.io.config.ts` rather than importing it, because a
 * probe run must keep the acceptance guarantees even if the integration suite
 * changes: no vacuous empty run, unhandled errors fail on every OS, and one file
 * per worker so the probes never race on a shared fixture path. `tests/io` keeps
 * its own plan-checked config; the probes are registered nowhere else.
 */
export default defineConfig({
  test: {
    environment: 'node',
    include: ['tests/io-probe/**/*.test.ts'],
    exclude: [
      ...configDefaults.exclude,
      'dist/**',
      // Platform-specific suites are selected by file name so a run never
      // collects a suite it cannot execute, matching the unit config.
      process.platform === 'win32'
        ? '**/*.posix.test.ts'
        : '**/*.win32.test.ts',
    ],
    passWithNoTests: false,
    dangerouslyIgnoreUnhandledErrors: false,
    testTimeout: 120_000,
    hookTimeout: 120_000,
    teardownTimeout: 30_000,
    fileParallelism: false,
  },
});
