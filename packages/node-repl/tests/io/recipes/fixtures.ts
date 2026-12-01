/**
 * @license
 * Copyright 2026 Qwen Team
 * SPDX-License-Identifier: Apache-2.0
 */

/**
 * Shared recipe fixtures.
 *
 * Recipe paths are resolved at run time from a caller-provided base directory so
 * no fixture embeds a personal or absolute path. The base defaults to a
 * subdirectory of the OS temp directory; the development stub treats paths as
 * opaque identities and never touches disk.
 */

import { tmpdir } from 'node:os';
import { resolve } from 'node:path';

export interface RecipeFixtures {
  /** Opaque session handle for MCP-shaped recipes. */
  readonly session: string;
  /** Resolve one fixture name under the run's dynamic base directory. */
  fixture(name: string): string;
}

export function createRecipeFixtures(
  baseDirectory = resolve(tmpdir(), 'node-repl-i31-recipes'),
  session = 'recipe-session-1',
): RecipeFixtures {
  return {
    session,
    fixture: (name: string) => resolve(baseDirectory, name),
  };
}
