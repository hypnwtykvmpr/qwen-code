/**
 * @license
 * Copyright 2026 Qwen Team
 * SPDX-License-Identifier: Apache-2.0
 */

import { describe, expect, it, vi } from 'vitest';

import { NodeReplKernelManager } from '../kernel-manager.js';
import type { ToolResult } from './types.js';

const response = {
  serverTime: '2026-01-01T00:00:00.000Z',
  utcOffsetMinutes: 0,
  visibleText: '',
  session: null,
};

interface Internals {
  kernel: unknown;
  inflight: unknown;
  handleFrame(handle: unknown, frame: unknown): void;
  invalidateKernel(reason: string): Promise<void>;
}

function frame(callId: string): unknown {
  return {
    type: 'ioRequest',
    execId: 'exec-1',
    callId,
    method: 'status',
    payload: { operation: 'op-1' },
  };
}

function setup(options: {
  pendingMax: number;
  replyMaxBytes: number;
  inFlight: number;
  dispatch: () => Promise<ToolResult<unknown>>;
}) {
  const sent: string[] = [];
  const settle = vi.fn();
  const manager = Object.create(NodeReplKernelManager.prototype) as Internals;
  const handle = {
    generation: 1,
    pid: 1,
    toKernel: { write: (line: string) => sent.push(line) },
  };
  const controllers = new Set<AbortController>();
  for (let index = 0; index < options.inFlight; index += 1) {
    controllers.add(new AbortController());
  }
  const inflight = {
    execId: 'exec-1',
    settled: false,
    settle,
    managedIo: {
      retryTimestamp: 1,
      dispatch: options.dispatch,
      limits: {
        requestMaxBytes: 4_096,
        replyMaxBytes: options.replyMaxBytes,
        writeMaxBytes: 1_024,
        readMaxBytes: 1_024,
        pendingMax: options.pendingMax,
      },
    },
    ioControllers: controllers,
    ioLastSeq: 0,
  };
  manager.kernel = handle;
  manager.inflight = inflight;
  manager.invalidateKernel = async () => undefined;
  return { manager, handle, inflight, sent, settle };
}

function frames(sent: string[]): Array<Record<string, unknown>> {
  return sent.map((line) => JSON.parse(line) as Record<string, unknown>);
}

describe('manager ioRequest dispatch', () => {
  it('refuses at capacity before dispatch and advances the sequence', () => {
    const dispatch = vi.fn(async () => ({
      ok: true as const,
      response,
      result: {},
    }));
    const { manager, handle, inflight, sent } = setup({
      pendingMax: 2,
      replyMaxBytes: 4_096,
      inFlight: 2,
      dispatch,
    });
    manager.handleFrame(handle, frame('exec-1:1'));
    expect(dispatch).not.toHaveBeenCalled();
    expect(inflight.ioLastSeq).toBe(1);
    const out = frames(sent);
    expect(out).toHaveLength(1);
    expect(
      (out[0] as { result: { ok: boolean; error: { code: string } } }).result,
    ).toMatchObject({
      ok: false,
      error: { code: 'CAPACITY_EXCEEDED' },
    });
  });

  it('dispatches a duplicate callId once and fails the protocol', async () => {
    const dispatch = vi.fn(async () => ({
      ok: true as const,
      response,
      result: {},
    }));
    const { manager, handle, sent, settle } = setup({
      pendingMax: 2,
      replyMaxBytes: 4_096,
      inFlight: 0,
      dispatch,
    });
    manager.handleFrame(handle, frame('exec-1:1'));
    await Promise.resolve();
    await Promise.resolve();
    expect(dispatch).toHaveBeenCalledTimes(1);
    expect(sent).toHaveLength(1);
    manager.handleFrame(handle, frame('exec-1:1'));
    expect(dispatch).toHaveBeenCalledTimes(1);
    await Promise.resolve();
    await Promise.resolve();
    await Promise.resolve();
    expect(settle).toHaveBeenCalledTimes(1);
  });

  it('replaces an oversized reply with a bounded error frame', async () => {
    const dispatch = vi.fn(async () => ({
      ok: true as const,
      response,
      result: { blob: 'x'.repeat(2_000) },
    }));
    const { manager, handle, sent } = setup({
      pendingMax: 1,
      replyMaxBytes: 512,
      inFlight: 0,
      dispatch,
    });
    manager.handleFrame(handle, frame('exec-1:1'));
    await Promise.resolve();
    await Promise.resolve();
    const out = frames(sent);
    expect(out).toHaveLength(1);
    const result = (
      out[0] as { result: { ok: boolean; error: { code: string } } }
    ).result;
    expect(result.ok).toBe(false);
    expect(result.error.code).toBe('RESPONSE_TOO_LARGE');
    expect(Buffer.byteLength(sent[0] as string, 'utf8')).toBeLessThanOrEqual(
      512,
    );
  });
});
