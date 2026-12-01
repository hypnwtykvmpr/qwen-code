/**
 * @license
 * Copyright 2026 Qwen Team
 * SPDX-License-Identifier: Apache-2.0
 */

import { describe, expect, it } from 'vitest';

import {
  DEFAULT_MANAGED_IO_LIMITS,
  MANAGED_IO_METHODS,
  isManagedIoMethod,
  isRequestIdShape,
  validateManagedIoRequest,
  validateManagedIoResult,
} from './kernel-io-contract.js';

const limits = {
  ...DEFAULT_MANAGED_IO_LIMITS,
  requestMaxBytes: 1_024,
  replyMaxBytes: 1_024,
};

function request(overrides: Record<string, unknown> = {}): unknown {
  return {
    type: 'ioRequest',
    execId: 'exec-1',
    callId: 'exec-1:1',
    method: 'spawn',
    payload: {
      requestId: 'r1.1.0123456789abcdef0123456789abcdef',
      program: 'x',
      mode: 'bytes',
    },
    ...overrides,
  };
}

describe('managed-I/O contract', () => {
  it('accepts a bounded request whose method is supported', () => {
    const result = validateManagedIoRequest(request(), limits);
    expect(result.ok).toBe(true);
  });

  it('rejects an unsupported method with a capability error', () => {
    const result = validateManagedIoRequest(
      request({ method: 'method-that-is-not-supported' }),
      limits,
    );
    expect(result).toMatchObject({ ok: false, code: 'CAPABILITY_UNAVAILABLE' });
  });

  it('rejects a malformed call id or exec id', () => {
    expect(
      validateManagedIoRequest(request({ callId: '' }), limits),
    ).toMatchObject({
      ok: false,
      code: 'PROTOCOL_VIOLATION',
    });
    expect(
      validateManagedIoRequest(request({ execId: '' }), limits),
    ).toMatchObject({
      ok: false,
      code: 'PROTOCOL_VIOLATION',
    });
  });

  it('bounds the whole encoded frame, not only its payload', () => {
    const tight = { ...DEFAULT_MANAGED_IO_LIMITS, requestMaxBytes: 100 };
    const smallPayload = request({ payload: { x: 'y'.repeat(60) } });
    expect(validateManagedIoRequest(smallPayload, tight)).toMatchObject({
      ok: false,
      code: 'FRAME_TOO_LARGE',
    });
  });

  it('rejects a request above the configured byte bound', () => {
    const result = validateManagedIoRequest(
      request({ payload: { blob: 'x'.repeat(2_000) } }),
      limits,
    );
    expect(result).toMatchObject({ ok: false, code: 'FRAME_TOO_LARGE' });
  });

  it('accepts a bounded result and rejects an oversized one', () => {
    const result = {
      type: 'ioResult',
      execId: 'exec-1',
      callId: 'exec-1:1',
      result: {
        ok: true,
        response: {
          serverTime: '',
          utcOffsetMinutes: 0,
          visibleText: '',
          session: null,
        },
        result: { operation: 'op-1' },
      },
    };
    expect(validateManagedIoResult(result, limits)).not.toBeNull();
    const huge = {
      ...result,
      result: {
        ...(result.result as object),
        result: { blob: 'y'.repeat(2_000) },
      },
    };
    expect(validateManagedIoResult(huge, limits)).toBeNull();
  });

  it('recognises only the documented request-id shapes', () => {
    expect(isRequestIdShape('r1.1.0123456789abcdef0123456789abcdef')).toBe(
      true,
    );
    expect(isRequestIdShape('uuid')).toBe(false);
    expect(isRequestIdShape('r1.0.0123456789abcdef0123456789abcdef')).toBe(
      true,
    );
  });
  it('accepts pipeline as a first-class managed-I/O method', () => {
    expect(MANAGED_IO_METHODS).toContain('pipeline');
    expect(isManagedIoMethod('pipeline')).toBe(true);
    expect(
      validateManagedIoRequest(
        request({
          method: 'pipeline',
          payload: {
            requestId: 'r1.1.0123456789abcdef0123456789abcdef',
            stages: [{ program: 'a.exe' }],
            stdin: 'closed',
          },
        }),
        limits,
      ),
    ).toMatchObject({ ok: true });
  });
});
