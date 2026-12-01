/**
 * @license
 * SPDX-License-Identifier: Apache-2.0
 */

/**
 * Exact kernel/host managed-I/O seam.
 *
 * The persistent kernel sends one bounded request per `nodeRepl.io` call. The
 * host binds the trusted session context and dispatches to the same
 * ManagedOperationBroker used by the MCP tools; this module owns only the wire
 * shape and its bounds.
 */

import type {
  OperationStreams,
  OperationStatus,
  StartSpec,
  SpawnSpec,
  ToolResult,
} from './types.js';

export type ManagedIoMethod =
  | 'spawn'
  | 'shell'
  | 'cmdFile'
  | 'pipeline'
  | 'copy'
  | 'pipeListen'
  | 'pipeConnect'
  | 'pipeAccept'
  | 'pipeStatus'
  | 'pipeReadLive'
  | 'pipeWrite'
  | 'pipeClose'
  | 'pipeShutdown'
  | 'listenerClose'
  | 'status'
  | 'wait'
  | 'ready'
  | 'cancel'
  | 'extendDeadline'
  | 'readRetained'
  | 'write'
  | 'closeStdin'
  | 'resize'
  | 'artifacts'
  | 'fileSource'
  | 'fileSink'
  | 'endpointStatus'
  | 'endpointRead'
  | 'endpointClose';

export const MANAGED_IO_METHODS: readonly ManagedIoMethod[] = [
  'spawn',
  'shell',
  'cmdFile',
  'pipeline',
  'copy',
  'pipeListen',
  'pipeConnect',
  'pipeAccept',
  'pipeStatus',
  'pipeReadLive',
  'pipeWrite',
  'pipeClose',
  'pipeShutdown',
  'listenerClose',
  'status',
  'wait',
  'ready',
  'cancel',
  'extendDeadline',
  'readRetained',
  'write',
  'closeStdin',
  'resize',
  'artifacts',
  'fileSource',
  'fileSink',
  'endpointStatus',
  'endpointRead',
  'endpointClose',
];

export interface ManagedIoLimits {
  /** Maximum encoded ioRequest frame. */
  readonly requestMaxBytes: number;
  /** Maximum whole encoded ioResult frame (type, execId, callId and result). */
  readonly replyMaxBytes: number;
  /** Maximum raw byte count of a write payload on the JS edge. */
  readonly writeMaxBytes: number;
  /** Maximum retained-read page returned to the kernel. */
  readonly readMaxBytes: number;
  /** Maximum pending calls per execution. */
  readonly pendingMax: number;
}

export const DEFAULT_MANAGED_IO_LIMITS: ManagedIoLimits = {
  requestMaxBytes: 1_048_576,
  replyMaxBytes: 4_194_304,
  writeMaxBytes: 262_144,
  readMaxBytes: 262_144,
  pendingMax: 64,
};

/** Supplied per exec by the host; not accepted from a cell. */
export interface ManagedIoExecOptions {
  readonly enabled: true;
  /** Host retry-timestamp seed used to mint request ids in this cell. */
  readonly retryTimestamp: number;
  readonly limits: ManagedIoLimits;
}

/** The host-side context captured in NodeReplExecRequest.managedIo. */
export interface ManagedIoHostContext {
  readonly retryTimestamp: number;
  readonly dispatch: (
    method: ManagedIoMethod,
    payload: unknown,
    signal: AbortSignal,
  ) => Promise<ToolResult<unknown>>;
  readonly limits: ManagedIoLimits;
}

export interface ManagedIoRequest {
  readonly type: 'ioRequest';
  readonly execId: string;
  /** Ephemeral identity for this call; never the durable spec.requestId. */
  readonly callId: string;
  readonly method: ManagedIoMethod;
  readonly payload: unknown;
}

export interface ManagedIoResult {
  readonly type: 'ioResult';
  readonly execId: string;
  readonly callId: string;
  readonly result: ToolResult<unknown>;
}

/**
 * Method payloads. Every operation-addressing method carries { operation } where
 * operation is the opaque operationId; stream methods additionally carry the
 * StreamRef. write supplies base64 text plus encoding:'base64'.
 */
export interface ManagedOperationView {
  readonly operationId: string;
  readonly requestId: string;
  readonly streams: OperationStreams;
}

const CALL_ID = /^[A-Za-z0-9._:-]{1,128}$/;

export function encodedBytes(value: unknown): number {
  return Buffer.byteLength(JSON.stringify(value), 'utf8');
}

export function isManagedIoMethod(value: unknown): value is ManagedIoMethod {
  return (
    typeof value === 'string' &&
    (MANAGED_IO_METHODS as readonly string[]).includes(value)
  );
}

export function isRequestIdShape(value: unknown): value is string {
  return (
    typeof value === 'string' &&
    (/^r1\.(0|[1-9][0-9]*)\.([0-9a-f]{32})$/.test(value) ||
      /^[0-9a-f]{8}-[0-9a-f]{4}-7[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/i.test(
        value,
      ))
  );
}

export type ManagedIoValidation =
  | { readonly ok: true; readonly request: ManagedIoRequest }
  | { readonly ok: false; readonly code: string; readonly message: string };

/**
 * Validates a host-side request before any dispatch. The exec identity is
 * checked by the manager against the owned child; this function checks the
 * bounded wire shape only.
 */
export function validateManagedIoRequest(
  value: unknown,
  limits: ManagedIoLimits,
): ManagedIoValidation {
  if (typeof value !== 'object' || value === null) {
    return {
      ok: false,
      code: 'PROTOCOL_VIOLATION',
      message: 'ioRequest is not an object',
    };
  }
  const message = value as Partial<ManagedIoRequest>;
  if (
    typeof message.execId !== 'string' ||
    message.execId.length === 0 ||
    message.execId.length > 128
  ) {
    return { ok: false, code: 'PROTOCOL_VIOLATION', message: 'invalid execId' };
  }
  if (typeof message.callId !== 'string' || !CALL_ID.test(message.callId)) {
    return { ok: false, code: 'PROTOCOL_VIOLATION', message: 'invalid callId' };
  }
  if (!isManagedIoMethod(message.method)) {
    return {
      ok: false,
      code: 'CAPABILITY_UNAVAILABLE',
      message: 'unsupported managed-I/O method',
    };
  }
  if (encodedBytes(message) > limits.requestMaxBytes) {
    return {
      ok: false,
      code: 'FRAME_TOO_LARGE',
      message: 'ioRequest exceeds its bound',
    };
  }
  return { ok: true, request: message as ManagedIoRequest };
}

export function validateManagedIoResult(
  value: unknown,
  limits: ManagedIoLimits,
): ManagedIoResult | null {
  if (typeof value !== 'object' || value === null) {
    return null;
  }
  const message = value as Partial<ManagedIoResult>;
  if (
    typeof message.execId !== 'string' ||
    typeof message.callId !== 'string' ||
    !CALL_ID.test(message.callId) ||
    typeof message.result !== 'object' ||
    message.result === null ||
    typeof (message.result as { ok?: unknown }).ok !== 'boolean'
  ) {
    return null;
  }
  if (encodedBytes(message.result) > limits.replyMaxBytes) {
    return null;
  }
  return message as ManagedIoResult;
}

export type ManagedSpawnSpec = StartSpec<SpawnSpec>;

export type ManagedSpawnResult = ManagedOperationView;

export type ManagedStatusResult = OperationStatus;
