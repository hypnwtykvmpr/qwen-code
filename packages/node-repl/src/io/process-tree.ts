/**
 * @license
 * SPDX-License-Identifier: Apache-2.0
 */

/**
 * Read-only process observation, served by the provisioned addon.
 *
 * The addon answers one synchronous call with a JSON envelope, so this module
 * only validates the request, keeps the answer inside the declared shape and
 * maps a refusal to the public error set. It never opens a process handle
 * itself, never terminates anything and never shells out to WMI/CIM.
 */

import type { ProcessTreeSnapshotCall } from './native-ownership.js';
import { failure, success } from './response.js';
import type {
  ProcessTreeInclude,
  ProcessTreeResult,
  ProcessTreeSpec,
  OperationError,
  ToolResult,
} from './types.js';

/** Hard bound shared with the native page. */
export const PROCESS_TREE_MAX_NODES = 8192;
const IMAGE_NAME_MAX = 260;
const MAX_U32 = 0xffff_ffff;

export interface ProcessTreeService {
  readonly supported: boolean;
  readonly detail: string;
  snapshot(input: unknown): ToolResult<ProcessTreeResult>;
}

function invalid(message: string): OperationError {
  return {
    code: 'ARGUMENT_INVALID',
    phase: 'admission',
    message,
    retryable: false,
    capability: 'io.process.tree',
  };
}

function boundedInteger(value: unknown, max: number): value is number {
  return (
    typeof value === 'number' &&
    Number.isSafeInteger(value) &&
    value >= 0 &&
    value <= max
  );
}

function parseInclude(value: unknown): ProcessTreeInclude {
  if (value === undefined) return {};
  if (typeof value !== 'object' || value === null || Array.isArray(value))
    throw new Error('include must be an object');
  const input = value as Record<string, unknown>;
  for (const key of Object.keys(input))
    if (key !== 'imagePath' && key !== 'commandLine')
      throw new Error(`include.${key} is not a declared field`);
  if (
    input['imagePath'] !== undefined &&
    typeof input['imagePath'] !== 'boolean'
  )
    throw new Error('include.imagePath must be a boolean');
  if (
    input['commandLine'] !== undefined &&
    typeof input['commandLine'] !== 'boolean'
  )
    throw new Error('include.commandLine must be a boolean');
  return {
    ...(input['imagePath'] === true ? { imagePath: true } : {}),
    ...(input['commandLine'] === true ? { commandLine: true } : {}),
  };
}

/** The exact request, validated before it reaches the native page. */
export function parseProcessTreeSpec(input: unknown): ProcessTreeSpec {
  if (input === undefined || input === null) return {};
  if (typeof input !== 'object' || Array.isArray(input))
    throw new Error('process_tree arguments must be an object');
  const value = input as Record<string, unknown>;
  for (const key of Object.keys(value))
    if (
      ![
        'rootPid',
        'rootCreatedAt',
        'imageName',
        'include',
        'maxNodes',
      ].includes(key)
    )
      throw new Error(`${key} is not a declared process_tree field`);
  const spec: ProcessTreeSpec = {};
  if (value['rootPid'] !== undefined) {
    if (
      !boundedInteger(value['rootPid'], MAX_U32) ||
      (value['rootPid'] as number) < 1
    )
      throw new Error('rootPid must be a positive process id');
    spec.rootPid = value['rootPid'] as number;
  }
  if (value['rootCreatedAt'] !== undefined) {
    if (!boundedInteger(value['rootCreatedAt'], Number.MAX_SAFE_INTEGER))
      throw new Error('rootCreatedAt must be an exact non-negative count');
    spec.rootCreatedAt = value['rootCreatedAt'] as number;
    if (spec.rootPid === undefined)
      throw new Error('rootCreatedAt needs the rootPid it identifies');
  }
  if (value['imageName'] !== undefined) {
    if (
      typeof value['imageName'] !== 'string' ||
      value['imageName'].length === 0 ||
      value['imageName'].length > IMAGE_NAME_MAX
    )
      throw new Error('imageName must be a bounded non-empty file name');
    spec.imageName = value['imageName'];
  }
  if (value['maxNodes'] !== undefined) {
    if (
      !boundedInteger(value['maxNodes'], PROCESS_TREE_MAX_NODES) ||
      (value['maxNodes'] as number) < 1
    )
      throw new Error(
        `maxNodes must be an exact count from 1 through ${PROCESS_TREE_MAX_NODES}`,
      );
    spec.maxNodes = value['maxNodes'] as number;
  }
  const include = parseInclude(value['include']);
  if (include.imagePath !== undefined || include.commandLine !== undefined)
    spec.include = include;
  return spec;
}

/** The JSON the addon reads, with the documented camelCase field names. */
function nativeSpec(spec: ProcessTreeSpec): string {
  return JSON.stringify({
    ...(spec.rootPid === undefined ? {} : { rootPid: spec.rootPid }),
    ...(spec.rootCreatedAt === undefined
      ? {}
      : { rootCreatedAt: spec.rootCreatedAt }),
    ...(spec.imageName === undefined ? {} : { imageName: spec.imageName }),
    includeImagePath: spec.include?.imagePath === true,
    includeCommandLine: spec.include?.commandLine === true,
    maxNodes: spec.maxNodes ?? 1024,
  });
}

function nodeShape(node: unknown): node is Record<string, unknown> {
  if (typeof node !== 'object' || node === null) return false;
  const value = node as Record<string, unknown>;
  return (
    boundedInteger(value['pid'], MAX_U32) &&
    boundedInteger(value['parentPid'], MAX_U32) &&
    (value['parentLink'] === 'root' ||
      value['parentLink'] === 'verified' ||
      value['parentLink'] === 'parent-exited-or-reused') &&
    boundedInteger(value['createdAt'], Number.MAX_SAFE_INTEGER) &&
    typeof value['imageName'] === 'string' &&
    boundedInteger(value['depth'], MAX_U32)
  );
}

function mapNativeCode(code: unknown): OperationError['code'] {
  if (code === 'PROCESS_NOT_FOUND' || code === 'PROCESS_IDENTITY_STALE')
    return code;
  if (code === 'NATIVE_INVALID_ARGUMENT') return 'ARGUMENT_INVALID';
  if (code === 'NATIVE_UNSUPPORTED_PLATFORM') return 'CAPABILITY_UNAVAILABLE';
  return 'NATIVE_ERROR';
}

export function createProcessTreeService(
  call: ProcessTreeSnapshotCall | undefined,
): ProcessTreeService {
  if (call === undefined) {
    return Object.freeze({
      supported: false,
      detail:
        'The provisioned addon exports no process snapshot; process_tree stays unavailable and no tasklist or WMI fallback is used.',
      snapshot: () =>
        failure(
          {
            code: 'CAPABILITY_UNAVAILABLE',
            phase: 'admission',
            message: 'This host cannot observe processes natively.',
            retryable: false,
            capability: 'io.process.tree',
          },
          undefined,
        ),
    });
  }
  return Object.freeze({
    supported: true,
    detail:
      'Read-only process tree from one native system snapshot: parent links are verified by creation time, extras open only selected nodes, and nothing is terminated.',
    snapshot(input: unknown): ToolResult<ProcessTreeResult> {
      let spec: ProcessTreeSpec;
      try {
        spec = parseProcessTreeSpec(input);
      } catch (error) {
        return failure(invalid((error as Error).message), undefined);
      }
      let envelope: unknown;
      try {
        envelope = JSON.parse(call(nativeSpec(spec)));
      } catch {
        return failure(
          {
            code: 'NATIVE_ERROR',
            phase: 'lookup',
            message: 'The native process snapshot failed.',
            retryable: false,
            capability: 'io.process.tree',
          },
          undefined,
        );
      }
      const parsed = envelope as {
        ok?: unknown;
        value?: unknown;
        error?: { code?: unknown; message?: unknown };
      };
      if (parsed?.ok !== true) {
        const code = mapNativeCode(parsed?.error?.code);
        return failure(
          {
            code,
            phase:
              code === 'PROCESS_NOT_FOUND' || code === 'PROCESS_IDENTITY_STALE'
                ? 'lookup'
                : 'admission',
            message:
              typeof parsed?.error?.message === 'string'
                ? parsed.error.message
                : 'The native process snapshot failed.',
            retryable: false,
            ...(code === 'CAPABILITY_UNAVAILABLE'
              ? { capability: 'io.process.tree' as const }
              : {}),
          },
          undefined,
        );
      }
      const value = parsed.value as Record<string, unknown> | null;
      if (
        typeof value !== 'object' ||
        value === null ||
        !Array.isArray(value['nodes']) ||
        !value['nodes'].every(nodeShape) ||
        !boundedInteger(value['snapshotAt'], Number.MAX_SAFE_INTEGER) ||
        typeof value['truncated'] !== 'boolean'
      )
        return failure(
          {
            code: 'NATIVE_ERROR',
            phase: 'lookup',
            message: 'The native process snapshot is malformed.',
            retryable: false,
            capability: 'io.process.tree',
          },
          undefined,
        );
      return success(value as unknown as ProcessTreeResult);
    },
  });
}

let service: ProcessTreeService | null = null;

/** One service per broker, installed by the server that loaded the addon. */
export function setProcessTreeService(next: ProcessTreeService | null): void {
  service = next;
}

export function processTreeService(): ProcessTreeService | null {
  return service;
}
