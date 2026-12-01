/**
 * @license
 * SPDX-License-Identifier: Apache-2.0
 */

/**
 * Verified private protection for state and lock roots.
 *
 * POSIX roots are tightened in pure TypeScript: the root itself must be a
 * same-owner 0700 directory and never a link. The tree inside needs no scan —
 * only the owner can create entries inside an owner-only root, so the
 * protection boundary is the root. Windows roots need a real owner/DACL
 * writer policy, which only the native bootstrap can apply and verify; there
 * is no JavaScript fallback because a best-effort ACL edit would silently
 * trust an unverified tree.
 */

import { loadOwnershipBootstrap } from './native-ownership.js';
import { securePosixDirectory } from './journal.js';

export class StateRootProtectionError extends Error {
  readonly detail: Readonly<Record<string, unknown>>;

  constructor(message: string, detail: Readonly<Record<string, unknown>> = {}) {
    super(message);
    this.name = 'StateRootProtectionError';
    this.detail = detail;
  }
}

/**
 * Resolution falls to the declared development root or the installed artifact
 * root, exactly as the ownership loader qualifies it. Protection is a property
 * of the install, never of the backend override a caller selected.
 */
function ownershipResolveRoot(): { readonly root?: string } {
  const declared = process.env['NATIVE_IO_DEVELOPMENT_ROOT'];
  return declared === undefined ? {} : { root: declared };
}

/**
 * Protects one same-owner root in place before any service opens files inside
 * it. Existing children keep their content; Windows children are normalized to
 * inherit the protected root policy. Foreign ownership is refused rather than
 * repaired; a POSIX root that is itself a link is refused, and on Windows
 * links and reparse points inside the tree are refused under the native
 * policy.
 */
export function protectStateRoot(directory: string): void {
  if (process.platform !== 'win32') {
    securePosixDirectory(directory);
    return;
  }
  const loaded = loadOwnershipBootstrap(ownershipResolveRoot());
  if (!loaded.available) {
    throw new StateRootProtectionError(
      `cannot protect the state root: the native bootstrap is unavailable (${loaded.reason})`,
      { directory, reason: loaded.reason, detail: loaded.detail },
    );
  }
  const secure = loaded.bootstrap.secureDirectory;
  if (secure === undefined) {
    throw new StateRootProtectionError(
      'cannot protect the state root: the addon has no secureDirectory capability',
      { directory },
    );
  }
  const result = secure(directory);
  if (!result.ok) {
    throw new StateRootProtectionError(
      `cannot protect the state root: ${result.message}`,
      { directory, code: result.code },
    );
  }
}
