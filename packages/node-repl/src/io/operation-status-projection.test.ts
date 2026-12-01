/**
 * @license
 * SPDX-License-Identifier: Apache-2.0
 */

import { describe, expect, it } from 'vitest';

import { withCurrentOwnerExpiry } from './operation-status-projection.js';
import type { OperationStatus, Owner } from './types.js';

const owner: Owner = {
  hostId: 'host',
  brokerInstance: 'broker',
  sessionId: 's-00000000-0000-0000-0000-000000000000',
  generation: 1,
};

const stored = {
  version: 4,
  owner,
  workerIncarnation: null,
  operationId: 'op.retained',
  requestId: 'r1.1700000000000.' + 'a'.repeat(32),
  lifetime: 'session',
  state: 'succeeded',
  terminal: 'succeeded',
  terminalCause: { kind: 'completed' },
  secondaryErrors: [],
  cleanupComplete: true,
  cleanupScope: null,
  cleanupCertainty: 'proved',
  outputComplete: true,
  streams: [],
  stages: [],
  startedAt: null,
  deadlineAt: null,
  expiresAt: '2026-01-02T03:04:05.000Z',
  heartbeatAt: null,
  resolved: {},
  retainedRange: null,
  artifacts: [],
  nativeError: null,
} as unknown as OperationStatus;

describe('operation status projection', () => {
  it('replaces only the owning-session expiry and never mutates the stored status', () => {
    const projected = withCurrentOwnerExpiry(stored, {
      describeOwner: (candidate) =>
        candidate === owner ? { expiresAt: '2026-01-02T03:09:05.000Z' } : null,
    });
    expect(projected).not.toBe(stored);
    expect(projected.expiresAt).toBe('2026-01-02T03:09:05.000Z');
    expect(stored.expiresAt).toBe('2026-01-02T03:04:05.000Z');
    expect(projected.owner).toBe(stored.owner);
    expect(projected.version).toBe(stored.version);
    expect(projected.terminal).toBe(stored.terminal);
    expect(projected.terminalCause).toBe(stored.terminalCause);
    expect(projected.streams).toBe(stored.streams);
    expect(projected.cleanupComplete).toBe(stored.cleanupComplete);
  });

  it('projects null when the owner is absent, unknown or unavailable', () => {
    expect(withCurrentOwnerExpiry(stored, undefined).expiresAt).toBeNull();
    expect(withCurrentOwnerExpiry(stored, null).expiresAt).toBeNull();
    expect(withCurrentOwnerExpiry(stored, {}).expiresAt).toBeNull();
    expect(
      withCurrentOwnerExpiry(stored, { describeOwner: () => null }).expiresAt,
    ).toBeNull();
    expect(stored.expiresAt).toBe('2026-01-02T03:04:05.000Z');
  });
});
