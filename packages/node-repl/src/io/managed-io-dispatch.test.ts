/**
 * @license
 * Copyright 2026 Qwen Team
 * SPDX-License-Identifier: Apache-2.0
 */

import { describe, expect, it } from 'vitest';

import {
  decideManagedIoDispatch,
  managedIoReplyFits,
} from '../kernel-manager.js';

const response = {
  serverTime: '2026-01-01T00:00:00.000Z',
  utcOffsetMinutes: 0,
  visibleText: '',
  session: null,
};

describe('managed-I/O dispatcher decisions', () => {
  it('accepts a strictly increasing canonical sequence', () => {
    expect(decideManagedIoDispatch('2', 0, 4, 1)).toEqual({
      accept: true,
      sequence: 2,
    });
  });

  it('rejects a duplicate or replayed sequence', () => {
    expect(decideManagedIoDispatch('1', 1, 4, 1)).toMatchObject({
      accept: false,
      code: 'PROTOCOL_VIOLATION',
    });
    expect(decideManagedIoDispatch('0', 0, 4, 0)).toMatchObject({
      accept: false,
      code: 'PROTOCOL_VIOLATION',
    });
  });

  it('rejects noncanonical suffixes instead of Number coercion', () => {
    for (const suffix of ['1e1', ' 1', '01', '1.0', '-1', 'x']) {
      expect(decideManagedIoDispatch(suffix, 0, 4, 0)).toMatchObject({
        accept: false,
        code: 'PROTOCOL_VIOLATION',
      });
    }
  });

  it('refuses at capacity but returns the advanced sequence', () => {
    expect(decideManagedIoDispatch('7', 2, 2, 6)).toEqual({
      accept: false,
      code: 'CAPACITY_EXCEEDED',
      message: 'too many pending managed-I/O calls',
      sequence: 7,
    });
  });

  it('bounds the whole ioResult frame, not the result alone', () => {
    const small = { ok: true as const, response, result: { operation: 'op' } };
    expect(managedIoReplyFits('exec-1', 'exec-1:1', small, 4_096)).toBe(true);
    const large = { ...small, result: { blob: 'x'.repeat(2_000) } };
    expect(managedIoReplyFits('exec-1', 'exec-1:1', large, 1_024)).toBe(false);
  });
});
