/**
 * @license
 * Copyright 2025 Qwen
 * SPDX-License-Identifier: Apache-2.0
 */

import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { defineConfig } from 'vitest/config';

const packageRoot = path.dirname(fileURLToPath(import.meta.url));
const platformExclude =
  process.platform === 'win32' ? '**/*.posix.test.ts' : '**/*.win32.test.ts';
const nativeRoot = path.join(packageRoot, 'dist', 'native');
// Platforms whose development root the globalSetup provisions.
const provisioned = ['win32', 'linux', 'darwin'].includes(process.platform);

export default defineConfig({
  test: {
    environment: 'node',
    include: ['src/**/*.test.ts'],
    reporters: ['default', 'junit'],
    outputFile: {
      junit: 'junit.xml',
    },
    // Platform-specific suites are selected by file name so a run never
    // collects a suite it must skip.
    exclude: ['**/node_modules/**', '**/dist/**', platformExclude],
    globalSetup: ['src/test-support/native-root.ts'],
    env: provisioned ? { NATIVE_IO_DEVELOPMENT_ROOT: nativeRoot } : {},
    // Kernel integration tests spawn real Node child processes.
    testTimeout: 60_000,
    hookTimeout: 60_000,
    // Unhandled errors are fatal on every platform; see the witness pin in
    // scripts/tests/unit-vitest-configs.test.ts.
    dangerouslyIgnoreUnhandledErrors: false,
  },
});
