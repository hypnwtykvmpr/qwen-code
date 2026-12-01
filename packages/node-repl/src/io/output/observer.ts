/** SPDX-License-Identifier: Apache-2.0 */

import { constants } from 'node:os';
import type { DiagnosticErrorFact } from '../diagnostics.js';
import type { OutputStoreContext } from '../output-contract.js';
import { ERROR_CODES } from '../types.js';
import type {
  ArtifactOrigin,
  ErrorCode,
  OperationError,
  Owner,
} from '../types.js';

type Observer = OutputStoreContext['diagnostics'];
const nativeCodes: ReadonlySet<string> = new Set([
  ...ERROR_CODES,
  'DEADLINE_ELAPSED',
  ...Object.keys(constants.errno),
]);
const fileCodes: Readonly<Record<string, ErrorCode>> = {
  ENOENT: 'FILE_NOT_FOUND',
  EEXIST: 'FILE_EXISTS',
  ENOSPC: 'DISK_FULL',
  EACCES: 'FILE_PERMISSION',
  EPERM: 'FILE_PERMISSION',
};

/** Called once by the owner of a newly settled failed I/O attempt, never a view. */
export function observeOutputError(
  observer: Observer,
  origin: ArtifactOrigin | null,
  caught: unknown,
  phase: OperationError['phase'],
  retainedBytes?: number,
): void {
  if (observer === undefined) return;
  try {
    const value =
      typeof caught === 'object' && caught !== null
        ? (caught as Record<string, unknown>)
        : {};
    const rawCode = value['code'];
    const code =
      typeof rawCode === 'string' && ERROR_CODES.includes(rawCode as ErrorCode)
        ? (rawCode as ErrorCode)
        : typeof rawCode === 'string' && Object.hasOwn(fileCodes, rawCode)
          ? fileCodes[rawCode]!
          : 'INTERNAL';
    const native =
      value['nativeCode'] ??
      (typeof rawCode === 'string' && Object.hasOwn(constants.errno, rawCode)
        ? rawCode
        : undefined);
    const partial = value['partialOutput'];
    const bytes =
      retainedBytes ??
      (typeof partial === 'object' && partial !== null
        ? (partial as Record<string, unknown>)['retainedBytes']
        : undefined);
    const fact: DiagnosticErrorFact = {
      code,
      phase,
      at: new Date().toISOString(),
      certainty: value['certainty'] === 'proved' ? 'proved' : 'uncertain',
      ...(origin === null
        ? {}
        : {
            owner: {
              sessionId: origin.owner.sessionId,
              generation: origin.owner.generation,
            },
            requestId: origin.requestId,
            ...(origin.kind === 'operation'
              ? { operationId: origin.operationId }
              : {}),
          }),
      ...((typeof native === 'number' && Number.isSafeInteger(native)) ||
      (typeof native === 'string' && nativeCodes.has(native))
        ? { nativeCode: native }
        : {}),
      ...(typeof bytes === 'number' && Number.isSafeInteger(bytes) && bytes >= 0
        ? { partialOutput: { retainedBytes: bytes } }
        : {}),
    };
    observer.error(fact);
  } catch {
    // Observation cannot alter I/O, ownership, or the original failure.
  }
}

export function observeRendering(
  observer: Observer,
  owner: Owner,
  durationMs: number,
): void {
  try {
    observer?.timing('rendering', durationMs, {
      sessionId: owner.sessionId,
      generation: owner.generation,
    });
  } catch {
    // Rendering output and its cursor do not depend on the observer.
  }
}
