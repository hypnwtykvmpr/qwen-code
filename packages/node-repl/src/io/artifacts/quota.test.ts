import { describe, expect, it } from 'vitest';

import { ArtifactQuota } from './quota.js';

describe('artifact quota', () => {
  it('prevents another storage owner borrowing uncounted recovery space', () => {
    const quota = new ArtifactQuota({
      installationBytes: 100,
      operationBytes: 100,
    });
    const existing = quota.reserve(10, 'request-a');
    if (!existing.ok) throw existing.error;
    quota.markRecoveryIncomplete('shell directory scan');
    expect(quota.available()).toBe(0);
    expect(quota.reserve(1, 'request-b')).toMatchObject({
      ok: false,
      error: { code: 'ARTIFACT_QUOTA_EXCEEDED' },
    });
    quota.release(existing.reservation);
    expect(quota.used()).toBe(0);
    expect(quota.reserve(1, 'request-c').ok).toBe(false);
  });
  it('refuses the loser of two concurrent reservations without charging it', () => {
    const quota = new ArtifactQuota({
      installationBytes: 100,
      operationBytes: 100,
    });
    const first = quota.reserve(60, 'request-a');
    expect(first.ok).toBe(true);
    const second = quota.reserve(60, 'request-b');
    expect(second.ok).toBe(false);
    if (!second.ok) {
      expect(second.error.code).toBe('ARTIFACT_QUOTA_EXCEEDED');
      expect(second.error.dimension).toBe('artifacts.perInstallationBytes');
    }
    expect(quota.used()).toBe(60);
    expect(quota.usedBy('request-b')).toBe(0);
    if (first.ok) {
      quota.release(first.reservation);
    }
    expect(quota.used()).toBe(0);
  });

  it('bounds each operation independently of the installation total', () => {
    const quota = new ArtifactQuota({
      installationBytes: 1000,
      operationBytes: 50,
    });
    const accepted = quota.reserve(40, 'request-a');
    expect(accepted.ok).toBe(true);
    const refused = quota.reserve(20, 'request-a');
    expect(refused.ok).toBe(false);
    if (!refused.ok) {
      expect(refused.error.dimension).toBe('artifacts.perOperationBytes');
    }
    expect(quota.used()).toBe(40);
  });

  it('accounts recovered bytes that a smaller bound could not have accepted', () => {
    const quota = new ArtifactQuota({
      installationBytes: 10,
      operationBytes: 10,
      recovered: { total: 40, byRequest: { 'request-a': 40 } },
    });
    expect(quota.used()).toBe(40);
    expect(quota.usedBy('request-a')).toBe(40);
    expect(quota.reserve(1, 'request-b').ok).toBe(false);
  });

  it('releases exactly once and never below zero', () => {
    const quota = new ArtifactQuota({
      installationBytes: 100,
      operationBytes: 100,
    });
    const reserved = quota.reserve(30, null);
    expect(reserved.ok).toBe(true);
    if (!reserved.ok) {
      return;
    }
    quota.release(reserved.reservation);
    quota.release(reserved.reservation);
    expect(quota.used()).toBe(0);
  });
});
