/**
 * @license
 * Copyright 2026 Qwen Team
 * SPDX-License-Identifier: Apache-2.0
 */

/**
 * The MCP tool surface used by the dropped-reply, inventory and artifact
 * recipes. Every method mirrors a declared tool handler:
 * `OperationToolHandlers.io_run`/`io_list`, `ArtifactToolHandlers`, and the
 * `io_lookup` / `session_*` schemas in api.md section 9.6. The type only
 * restates those declared shapes; it adds no method or field.
 */

import type {
  ArtifactExportToolResult,
  ArtifactReadToolResult,
} from '../../../src/io/artifact-tools.js';
import type { ListResult, RunResult } from '../../../src/io/operations.js';
import type {
  IoSpec,
  LookupResult,
  RenderMode,
  SessionDescriptor,
  SessionPage,
  ToolResult,
} from '../../../src/io/types.js';

export type RecipeDecoder =
  | 'utf-8'
  | 'utf-8-lossy'
  | 'utf-16le'
  | 'system-codepage'
  | 'bytes';

export interface RecipeToolClient {
  io_run(input: {
    session: string;
    requestId: string;
    spec: IoSpec;
    waitMs?: number;
    render?: RenderMode;
  }): Promise<ToolResult<RunResult>>;
  io_lookup(input: { requestId: string }): Promise<ToolResult<LookupResult>>;
  io_list(input: {
    session: string;
    cursor?: string;
  }): Promise<ToolResult<ListResult>>;
  session_list(input?: {
    cursor?: string;
    includeClosed?: boolean;
  }): Promise<ToolResult<SessionPage>>;
  session_resume(input: {
    session: string;
  }): Promise<ToolResult<SessionDescriptor>>;
  io_artifact_read(input: {
    receipt: string;
    cursor?: number | string;
    maxBytes: number;
    decoder: RecipeDecoder;
    gapCursor?: string;
    render?: RenderMode;
  }): Promise<ToolResult<ArtifactReadToolResult>>;
  io_artifact_export(input: {
    receipt: string;
    destination: string;
    overwrite?: boolean;
    digest?: 'sha-256';
  }): Promise<ToolResult<ArtifactExportToolResult>>;
}
