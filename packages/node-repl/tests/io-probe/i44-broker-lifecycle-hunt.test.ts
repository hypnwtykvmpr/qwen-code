/**
 * H1 hostile probes: broker lifecycle. Announced before writing in the H1
 * manifest (pin 3ee0a135, newFile). One file per probe scope so the probe suite
 * keeps its "no shared fixture" property.
 *
 * Contract under test: ACCEPTANCE API-01 precedence. Structural, then host and
 * broker, then current-broker session existence and live state, then ownership
 * and generation, then retained-record resolution, then incarnation, then fresh
 * semantic validation, then operation state. Generation is validated against the
 * session descriptor and a mismatch is SESSION_GENERATION_STALE, never
 * NATIVE_HANDLE_STALE. Capture-time owner values are provenance and never
 * authorize a current read, while expired and closed sessions still resolve
 * retained data (api.md:730).
 */
import { descriptorHandle } from '../../src/sessions/handles.js';

import { afterEach, describe, expect, it } from 'vitest';

import {
  completeSuccess,
  directories,
  harness,
  managedHandle,
  owner,
  requestId,
  spawnSpec,
  statusOf,
  waitUntil,
} from '../../src/io/operations.broker.harness.js';

const currentHandle = descriptorHandle({
  hostId: owner.hostId,
  brokerInstance: owner.brokerInstance,
  sessionId: owner.sessionId,
  generation: owner.generation + 1,
});

afterEach(async () => {
  const { rm } = await import('node:fs/promises');
  for (const directory of directories.splice(0)) {
    await rm(directory, { recursive: true, force: true }).catch(
      () => undefined,
    );
  }
});

describe('H1 broker lifecycle probes', () => {
  it('refuses a stale handle for a current-generation operation', async () => {
    const { broker, registry, backend, output } = await harness();
    try {
      // The session advances a generation between the two operations.
      registry.generation = owner.generation + 1;
      const fresh = await broker.run({
        session: currentHandle,
        requestId,
        spec: spawnSpec(),
        waitMs: 50,
      });
      expect(fresh.ok).toBe(true);
      if (!fresh.ok) return;
      const operationId = fresh.value.operation.operationId;
      await completeSuccess(backend, 'after-reset');
      const currentStatus = () => {
        const observed = broker.status({
          session: currentHandle,
          operation: operationId,
        });
        if (!observed.ok) throw observed.error;
        return observed.value;
      };
      await waitUntil(() => currentStatus().terminal !== null);

      // The operation belongs to the current generation, and the caller presents
      // the stale handle. api.md:730 + API-01: the handle's own generation must
      // fail before operation state is read.
      const stale = broker.status({
        session: managedHandle,
        operation: operationId,
      });
      expect(stale.ok ? 'accepted' : stale.error.code).toBe(
        'SESSION_GENERATION_STALE',
      );
      const cancel = await broker.cancel({
        session: managedHandle,
        operation: operationId,
      });
      expect(cancel.ok ? 'accepted' : cancel.error.code).toBe(
        'SESSION_GENERATION_STALE',
      );
    } finally {
      await broker.dispose();
      await output.close();
    }
  });

  it('refuses a stale handle for a retained read of another generation', async () => {
    const { broker, registry, backend, output } = await harness();
    try {
      const run = await broker.run({
        session: managedHandle,
        requestId,
        spec: spawnSpec(),
        waitMs: 50,
      });
      expect(run.ok).toBe(true);
      if (!run.ok) return;
      const operationId = run.value.operation.operationId;
      await completeSuccess(backend, 'before-reset');
      await waitUntil(() => statusOf(broker, operationId).terminal !== null);

      const selector = {
        operation: operationId,
        streamNumber: 1,
        direction: 'out' as const,
      };
      const before = await broker.read({
        session: managedHandle,
        selector,
        cursor: 0,
        maxBytes: 16,
        decoder: 'utf-8',
      });
      expect(before.ok).toBe(true);

      // The session advances. A retained record is provenance, so the current
      // handle still resolves it; the stale handle must not.
      registry.generation = owner.generation + 1;

      const stale = await broker.read({
        session: managedHandle,
        selector,
        cursor: 0,
        maxBytes: 16,
        decoder: 'utf-8',
      });
      expect(stale.ok ? 'accepted' : stale.error.code).toBe(
        'SESSION_GENERATION_STALE',
      );

      const current = await broker.read({
        session: currentHandle,
        selector,
        cursor: 0,
        maxBytes: 16,
        decoder: 'utf-8',
      });
      expect(current.ok).toBe(true);
      if (current.ok) expect(current.value.data).toBe('before-reset');
    } finally {
      await broker.dispose();
      await output.close();
    }
  });

  it('leaves a committed terminal untouched when cancel arrives after it', async () => {
    const { broker, backend, output } = await harness();
    try {
      const run = await broker.run({
        session: managedHandle,
        requestId,
        spec: spawnSpec(),
        waitMs: 50,
      });
      if (!run.ok) throw run.error;
      const operationId = run.value.operation.operationId;
      await completeSuccess(backend, 'done');
      await waitUntil(() => statusOf(broker, operationId).terminal !== null);
      const before = statusOf(broker, operationId);
      const releasesBefore = backend.releaseCalls;
      const first = await broker.cancel({
        session: managedHandle,
        operation: operationId,
      });
      const second = await broker.cancel({
        session: managedHandle,
        operation: operationId,
      });
      expect(first.ok).toBe(true);
      expect(second.ok).toBe(true);
      const after = statusOf(broker, operationId);
      expect(after.terminal).toBe(before.terminal);
      expect(after.terminalCause).toEqual(before.terminalCause);
      expect(backend.cancelRequested).toBe(false);
      expect(backend.releaseCalls).toBe(releasesBefore);
    } finally {
      await broker.dispose();
      await output.close();
    }
  });

  it('resolves retained bytes for a closed session through the current handle', async () => {
    const { broker, registry, backend, output } = await harness();
    try {
      const run = await broker.run({
        session: managedHandle,
        requestId,
        spec: spawnSpec(),
        waitMs: 50,
      });
      if (!run.ok) throw run.error;
      const operationId = run.value.operation.operationId;
      await completeSuccess(backend, 'closed-session-bytes');
      await waitUntil(() => statusOf(broker, operationId).terminal !== null);
      registry.state = 'closed';
      const read = await broker.read({
        session: managedHandle,
        selector: { operation: operationId, streamNumber: 1, direction: 'out' },
        cursor: 0,
        maxBytes: 64,
        decoder: 'utf-8',
      });
      expect(read.ok).toBe(true);
      if (read.ok) expect(read.value.data).toBe('closed-session-bytes');
    } finally {
      await broker.dispose();
      await output.close();
    }
  });

  it('fences a stale handle for list and explain after a reset', async () => {
    const { broker, registry, backend, output } = await harness();
    try {
      const run = await broker.run({
        session: managedHandle,
        requestId,
        spec: spawnSpec(),
        waitMs: 50,
      });
      if (!run.ok) throw run.error;
      await completeSuccess(backend, 'listed');
      registry.generation = owner.generation + 1;
      const list = broker.list({ session: managedHandle });
      expect(list.ok ? 'accepted' : list.error.code).toBe(
        'SESSION_GENERATION_STALE',
      );
      const explain = await broker.explain({
        session: managedHandle,
        spec: spawnSpec(),
      });
      expect(explain.ok ? 'accepted' : explain.error.code).toBe(
        'SESSION_GENERATION_STALE',
      );
    } finally {
      await broker.dispose();
      await output.close();
    }
  });
});
