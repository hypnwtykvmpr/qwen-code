/**
 * @license
 * Copyright 2026 Qwen Team
 * SPDX-License-Identifier: Apache-2.0
 */

/**
 * Materialized from api.md section 9.3, File-to-stream copy.
 *
 * This is a development compile fixture. It uses only declared bridge methods
 * and proves no native or hub behavior; the development stub never runs it.
 */

import type {
  EndpointRef,
  FileSink,
  FileSource,
  NodeReplBridge,
  OperationHandle,
  StreamRef,
} from '../../../src/io/types.js';
import type { RecipeFixtures } from './fixtures.js';

/**
 * Builds one CopySpec side from the shared EndpointRef type. The switch is
 * exhaustive, so a new endpoint kind cannot be silently ignored here.
 */
function copySide(ref: EndpointRef): { stream: StreamRef } {
  switch (ref.kind) {
    case 'stream':
      return { stream: ref.stream };
    case 'file-source':
      return { stream: ref.source.stream };
    case 'file-sink':
      return { stream: ref.sink.stream };
    default: {
      const exhaustive: never = ref;
      return exhaustive;
    }
  }
}

export async function fileCopyRecipe(
  nodeRepl: NodeReplBridge,
  fixtures: RecipeFixtures,
): Promise<void> {
  let source: FileSource | undefined;
  let sink: FileSink | undefined;
  let copy: OperationHandle | undefined;
  try {
    source = await nodeRepl.io.file.source({
      requestId: nodeRepl.io.newRequestId(),
      path: fixtures.fixture('payload.bin'),
    });
    sink = await nodeRepl.io.file.sink({
      requestId: nodeRepl.io.newRequestId(),
      path: fixtures.fixture('copy.bin'),
      overwrite: false,
    });
    const sourceEndpoint: EndpointRef = source.ref();
    const sinkEndpoint: EndpointRef = sink.ref();
    // The lone-stream variant comes from the bridge constructor and maps through
    // the same exhaustive helper.
    const streamSide = copySide(nodeRepl.io.endpointRef(source.stream));
    if (streamSide.stream !== source.stream)
      throw new Error('endpointRef did not carry the stream reference');
    copy = await nodeRepl.io.copy({
      requestId: nodeRepl.io.newRequestId(),
      source: copySide(sourceEndpoint),
      sink: copySide(sinkEndpoint),
      hash: 'sha-256',
    });

    let snapshot = await copy.status();
    const waitUntil = performance.now() + 5000;
    while (!snapshot.terminal && performance.now() < waitUntil) {
      const next = await copy.wait({
        timeoutMs: 1000,
        afterVersion: snapshot.version,
      });
      snapshot = next.status;
      if (!next.done && !snapshot.terminal) {
        // Still running. The admission deadline governs; report rather than close.
      }
    }
    if (!snapshot.terminal) {
      throw new Error('still running after bounded wait');
    }
    if (snapshot.terminal !== 'succeeded') {
      const cancelled = await copy.cancel();
      if (cancelled.cleanup !== 'complete') {
        throw new Error('cleanup pending; inspect status');
      }
    }

    await sink.close({ drainDeadlineMs: 5000 });
    await source.close();
  } catch (error) {
    const cancellation = copy ? await copy.cancel() : null;
    if (!copy || cancellation?.cleanup === 'complete') {
      const cleanup = await Promise.allSettled([
        sink?.close({ drainDeadlineMs: 5000 }),
        source?.close(),
      ]);
      // Inspect cleanup results alongside the original error.
      void cleanup;
    }
    // Pending cleanup leaves borrowed endpoints session-owned and discoverable.
    throw error;
  }
}
