import { describe, expect, it } from 'vitest';

import {
  captureDesktopLock,
  captureProcessHandleCount,
  addonTargetForPlatform,
  wrapOwnershipBinding,
  type NativeOwnershipBinding,
  type OwnershipSnapshot,
} from './native-ownership.js';
import type { NativeOwnershipManifest } from './native-ownership-loader.js';

const manifest: NativeOwnershipManifest = {
  target: 'win32',
  arch: 'x64',
  nodeApiFloor: 8,
  buildVersion: '0.26.0',
  protocolVersion: '1.0',
  addon: { file: 'ownership.node', sha256: 'a'.repeat(64) },
  worker: {
    file: 'node-repl-io-worker.exe',
    sha256: 'b'.repeat(64),
    kind: 'native-worker',
  },
  runtime: { msvc: 'dynamic' },
};

function snapshot(): OwnershipSnapshot {
  return {
    token: 'token',
    version: 1,
    state: 'closed',
    revoked: false,
    closing: false,
    transition: 'closed',
    owner: {
      hostId: 'host',
      brokerInstance: 'broker',
      sessionId: 'session',
      generation: 1,
    },
    workerIncarnation: 'inc',
    incarnationEpoch: 1,
    workerPid: 10,
    outerJobActiveProcesses: 0,
    operationChildPid: null,
    contained: true,
    handshake: null,
    error: null,
    cleanup: null,
  };
}

class FakeBinding implements NativeOwnershipBinding {
  readonly build = {
    version: '0.26.0',
    target: 'windows',
    arch: 'x64',
    targetTriple: 'x86_64-pc-windows-msvc',
    nodeApiFloor: 8,
  };
  subscribeCalls = 0;
  unsubscribeCalls = 0;
  listener: ((token: string, value: OwnershipSnapshot) => void) | null = null;
  private nextSubscription = 1;

  claimWorker = () => ({ ok: false });
  startWorker = () => ({ ok: false });
  revoke = () => null;
  snapshot = () => null;
  close = () => null;
  stats = () => ({
    activeEntries: 0,
    pendingLaunches: 0,
    nativeUsers: 0,
    intake: true,
  });
  monotonicMillis = () => 0;

  subscribe(
    listener: (token: string, value: OwnershipSnapshot) => void,
  ): number {
    this.subscribeCalls += 1;
    this.listener = listener;
    return this.nextSubscription++;
  }

  unsubscribe(subscription: number): void {
    this.unsubscribeCalls += 1;
    if (subscription === this.nextSubscription - 1) {
      this.listener = null;
    }
  }
}

describe('ownership binding fanout', () => {
  it('installs one native listener for all subscribers and removes it when idle', () => {
    const binding = new FakeBinding();
    const bootstrap = wrapOwnershipBinding(binding, manifest, 'C:/worker.exe');
    const first: string[] = [];
    const second: string[] = [];
    const unsubscribeFirst = bootstrap.subscribe((token) => first.push(token));
    const unsubscribeSecond = bootstrap.subscribe((token) =>
      second.push(token),
    );

    expect(binding.subscribeCalls).toBe(1);
    binding.listener!('a', snapshot());
    expect(first).toEqual(['a']);
    expect(second).toEqual(['a']);

    unsubscribeFirst();
    expect(binding.unsubscribeCalls).toBe(0);
    binding.listener!('b', snapshot());
    expect(first).toEqual(['a']);
    expect(second).toEqual(['a', 'b']);

    unsubscribeSecond();
    expect(binding.unsubscribeCalls).toBe(1);
    expect(binding.listener).toBeNull();

    // A new subscriber after idle installs a fresh native subscription.
    const unsubscribeThird = bootstrap.subscribe(() => undefined);
    expect(binding.subscribeCalls).toBe(2);
    unsubscribeThird();
    expect(binding.unsubscribeCalls).toBe(2);
  });

  it('keeps delivering when one subscriber throws', () => {
    const binding = new FakeBinding();
    const bootstrap = wrapOwnershipBinding(binding, manifest, 'C:/worker.exe');
    const seen: string[] = [];
    const unsubscribeThrower = bootstrap.subscribe(() => {
      throw new Error('subscriber failure');
    });
    const unsubscribeSafe = bootstrap.subscribe((token) => seen.push(token));
    binding.listener!('a', snapshot());
    expect(seen).toEqual(['a']);
    unsubscribeThrower();
    unsubscribeSafe();
  });
});

describe('addon target spelling', () => {
  it('maps each platform to the addon build OS name', () => {
    expect(addonTargetForPlatform('win32')).toBe('windows');
    expect(addonTargetForPlatform('darwin')).toBe('macos');
    expect(addonTargetForPlatform('linux')).toBe('linux');
    expect(addonTargetForPlatform('freebsd')).toBe('freebsd');
  });
});

describe('desktop lock capture', () => {
  const fn = () => ({}) as never;
  it('captures only when all three exports are functions', () => {
    expect(captureDesktopLock({})).toBeUndefined();
    expect(captureDesktopLock({ desktopLockAcquire: fn })).toBeUndefined();
    expect(
      captureDesktopLock({ desktopLockAcquire: fn, desktopLockStatus: fn }),
    ).toBeUndefined();
    const lock = captureDesktopLock({
      desktopLockAcquire: fn,
      desktopLockStatus: fn,
      desktopLockRelease: fn,
    });
    expect(lock).toBeDefined();
    expect(Object.isFrozen(lock)).toBe(true);
  });
});

describe('process handle count capture', () => {
  it('passes the exact identity through and keeps only an exact count', () => {
    expect(captureProcessHandleCount({})).toBeUndefined();
    const seen: unknown[] = [];
    const answers: unknown[] = [17, null, 1.5, '3'];
    const count = captureProcessHandleCount({
      processHandleCount: (query: unknown) => {
        seen.push(query);
        return answers.shift();
      },
    });
    expect(count).toBeDefined();
    const identity = { pid: 4242, createdAt: 1_700_000_000_123 };
    expect([1, 2, 3, 4].map(() => count!(identity))).toEqual([
      17,
      null,
      null,
      null,
    ]);
    expect(seen).toEqual(Array(4).fill(identity));
  });
});
