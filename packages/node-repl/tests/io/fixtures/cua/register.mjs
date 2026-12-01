/**
 * @license
 * Copyright 2026 Qwen Team
 * SPDX-License-Identifier: Apache-2.0
 */

// Loaded into a kernel process through `NODE_OPTIONS=--import`. It installs a
// resolve hook that swaps the Computer Use runtime for the synthetic driver in
// this directory, so no test reaches the real desktop.
import { register } from 'node:module';

register('./hooks.mjs', import.meta.url);
