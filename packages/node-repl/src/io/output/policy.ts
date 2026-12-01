/**
 * @license
 * SPDX-License-Identifier: Apache-2.0
 */

/**
 * Capture-policy normalization and disposition rules.
 *
 * `auto` previews until the budget is exceeded and then promotes the complete
 * byte-zero prefix, `artifact` always retains from byte zero, `preview` reports
 * exact lossy ranges, and `discard` retains only counts and an optional digest.
 */

import type {
  LimitSet,
  OperationError,
  OutputDisposition,
  OutputSpec,
} from '../types.js';
import type { TeeSpec } from './tee.js';

const MAX_SINK_PATH_BYTES = 4096;

export interface CapturePolicy {
  readonly capture: 'auto' | 'preview' | 'artifact' | 'discard';
  readonly previewBytes: number;
  readonly tee: readonly TeeSpec[];
  readonly digest: boolean;
  readonly timing: 'off' | 'observed';
}

export type PolicyResult =
  | { ok: true; policy: CapturePolicy }
  | { ok: false; error: OperationError };

function invalid(
  message: string,
  dimension: string,
  code: OperationError['code'] = 'ARGUMENT_INVALID',
): PolicyResult {
  return {
    ok: false,
    error: { code, phase: 'admission', message, retryable: false, dimension },
  };
}

export function normalizeCapturePolicy(
  spec: OutputSpec | undefined,
  limits: LimitSet,
): PolicyResult {
  const capture = spec?.capture ?? 'auto';
  if (
    capture !== 'auto' &&
    capture !== 'preview' &&
    capture !== 'artifact' &&
    capture !== 'discard'
  ) {
    return invalid('capture policy is not canonical', 'capture');
  }

  const requested = spec?.previewBytes ?? limits.bytes.modelPreviewDefault;
  if (
    !Number.isSafeInteger(requested) ||
    requested <= 0 ||
    requested > limits.bytes.previewPerStream
  ) {
    return invalid(
      'previewBytes must be a positive exact byte count within the preview ceiling',
      'bytes.previewPerStream',
    );
  }

  const tee = spec?.tee ?? [];
  if (!Array.isArray(tee) || tee.length > limits.streams.perSession) {
    return invalid(
      'tee count exceeds the configured writer bound',
      'streams.perSession',
    );
  }
  for (const sink of tee) {
    if (
      sink === null ||
      typeof sink !== 'object' ||
      sink.sink !== 'file' ||
      typeof sink.path !== 'string' ||
      sink.path.length === 0 ||
      sink.path.includes('\0')
    ) {
      return invalid(
        'tee sinks must be non-empty file destinations',
        'tee.path',
      );
    }
    if (Buffer.byteLength(sink.path, 'utf8') > MAX_SINK_PATH_BYTES) {
      return invalid(
        'tee destination path exceeds the supported length',
        'tee.path',
        'ARGUMENT_TOO_LONG',
      );
    }
    if (sink.overwrite !== undefined && typeof sink.overwrite !== 'boolean') {
      return invalid('tee overwrite must be boolean', 'tee.overwrite');
    }
    if (sink.lossy !== undefined && typeof sink.lossy !== 'boolean') {
      return invalid('tee lossiness must be boolean', 'tee.lossy');
    }
  }

  const digest = spec?.digest;
  if (digest !== undefined && digest !== 'sha-256') {
    return invalid('digest must be sha-256 when requested', 'digest');
  }

  const timing = spec?.lineTimestamps ?? 'off';
  if (timing !== 'off' && timing !== 'observed') {
    return invalid('lineTimestamps is not a canonical mode', 'lineTimestamps');
  }

  return {
    ok: true,
    policy: {
      capture,
      previewBytes: requested,
      tee: [...tee],
      digest: digest === 'sha-256',
      timing,
    },
  };
}

export function dispositionFor(input: {
  policy: CapturePolicy;
  truncated: boolean;
  producerEnded: boolean;
  failed: boolean;
}): OutputDisposition {
  if (input.policy.capture === 'discard') {
    return 'discarded';
  }
  if (input.truncated) {
    return 'preview-truncated';
  }
  if (!input.producerEnded || input.failed) {
    return 'partial';
  }
  return 'complete';
}

export function keepsResidentPreview(policy: CapturePolicy): boolean {
  return policy.capture === 'auto' || policy.capture === 'preview';
}
