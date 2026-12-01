/**
 * @license
 * SPDX-License-Identifier: Apache-2.0
 */

/**
 * Lazy, experimental access to the native ownership control bootstrap.
 *
 * The seam is deliberately narrow and carries no kernel object: callers claim a
 * worker with captured owner/incarnation/config/environment inputs, then address
 * the claim by an opaque environment-local token. No native handle, descriptor
 * or pid is ever an authority; the reported pid is diagnostic only.
 *
 * Loading failure is a capability result. It never throws at import time and it
 * never changes the legacy REPL, kernel or CUA behaviour. Nothing here is wired
 * into the legacy endpoint. The experimental broker uses a validated product
 * bundle through native-execution; load failure keeps that capability absent.
 */

import { createRequire } from 'node:module';

import {
  resolveNativeOwnership,
  type NativeOwnershipManifest,
  type NativeOwnershipQualification,
  type NativeOwnershipResolution,
} from './native-ownership-loader.js';
import type { Owner } from './types.js';

export interface OwnershipEnvironmentCaptured {
  readonly kind: 'captured';
  readonly vars: Readonly<Record<string, string>>;
}

export interface OwnershipEnvironmentInherited {
  readonly kind: 'inherited';
}

export type OwnershipEnvironment =
  | OwnershipEnvironmentInherited
  | OwnershipEnvironmentCaptured;

export interface OwnershipClaimInput {
  readonly owner: Owner;
  readonly workerIncarnation: string;
  readonly incarnationEpoch?: number;
  readonly executable: string;
  readonly args?: readonly string[];
  readonly cwd?: string;
  readonly environment?: OwnershipEnvironment;
}

export type OwnershipState =
  | 'claimed'
  | 'launching'
  | 'running'
  | 'revoking'
  | 'closing'
  | 'closed'
  | 'failed';

export interface OwnershipCleanupView {
  readonly termination: 'not-requested' | 'requested' | 'observed';
  readonly jobEmptiness: 'unknown' | 'active' | 'empty';
  readonly pendingIo: 'none' | 'pending';
  readonly finalization: 'pending' | 'complete';
  readonly certainty: 'pending' | 'uncertain' | 'proved';
}

export interface OwnershipHandshakeView {
  readonly protocolVersion: string;
  readonly sessionId: string;
  readonly workerIncarnation: string;
  readonly incarnationEpoch: number;
  readonly cleanupScope: string;
  readonly cleanupCertainty: string;
  readonly buildVersion: string;
  readonly targetTriple: string;
}

export interface OwnershipSnapshot {
  readonly token: string;
  readonly version: number;
  readonly state: OwnershipState;
  readonly revoked: boolean;
  readonly closing: boolean;
  readonly transition: string;
  readonly owner: {
    readonly hostId: string;
    readonly brokerInstance: string;
    readonly sessionId: string;
    readonly generation: number;
  };
  readonly workerIncarnation: string;
  readonly incarnationEpoch: number;
  readonly workerPid: number | null;
  readonly outerJobActiveProcesses: number | null;
  readonly operationChildPid: number | null;
  readonly contained: boolean | null;
  readonly handshake: OwnershipHandshakeView | null;
  readonly error: {
    readonly code: string;
    readonly message: string;
    readonly win32Code: number | null;
  } | null;
  readonly cleanup: OwnershipCleanupView | null;
}

export interface OwnershipResult {
  readonly ok: boolean;
  readonly code?: string;
  readonly message?: string;
  readonly token?: string;
  /**
   * The two broker descriptors a Unix addon hands over on start. They belong to
   * the caller from the moment they are returned. A Windows addon names the
   * transport instead and publishes neither.
   */
  readonly controlFd?: number;
  readonly dataFd?: number;
}

export interface OwnershipBuildInfo {
  readonly version: string;
  readonly target: string;
  readonly arch: string;
  readonly targetTriple: string;
  readonly nodeApiFloor: number;
}

export interface OwnershipStats {
  readonly activeEntries: number;
  readonly pendingLaunches: number;
  readonly nativeUsers: number;
  readonly intake: boolean;
}

/** One holder recorded by the native desktop lock. */
export interface DesktopLockHolder {
  readonly pid: number;
  readonly thread: number;
  readonly sessionId: string;
  readonly hostId: string;
  readonly brokerInstance: string;
  readonly generation: number;
  readonly epoch: number;
  readonly state: string;
  readonly acquiredAtWallMs: number;
  readonly monotonicMs: number;
  readonly leaseId: string;
  /** Present only on an addon that records the login/display identity. */
  readonly loginSession?: string;
  readonly display?: string;
}

export type DesktopLockPrior =
  | { readonly state: 'absent' }
  | { readonly state: 'unreadable' }
  | {
      readonly state: 'known';
      readonly left: 'released' | 'abandoned' | 'unknown';
      readonly holder: DesktopLockHolder;
    };

export type DesktopLockAcquireResult =
  | {
      readonly ok: true;
      readonly acquired: true;
      readonly epoch: number;
      /** Absent on an addon built before the identity was recorded. */
      readonly loginSession?: string;
      readonly display?: string;
      readonly prior: DesktopLockPrior;
    }
  | {
      readonly ok: true;
      readonly acquired: false;
      readonly holder: DesktopLockHolder | null;
    };

export type DesktopLockStatus =
  | {
      readonly ok: true;
      readonly state: 'free' | 'abandoned' | 'held' | 'unknown';
      readonly holder: DesktopLockHolder | null;
    }
  | { readonly ok: false; readonly code: string; readonly message: string };

export type DesktopLockRelease =
  | { readonly ok: true; readonly released: boolean; readonly reason?: string }
  | { readonly ok: false; readonly code: string; readonly message: string };

export type DesktopLockIdentityResult =
  | {
      readonly ok: true;
      readonly loginSession: string;
      readonly display: string;
    }
  | { readonly ok: false; readonly code: string; readonly message: string };

export type DesktopLockHandoff =
  | {
      readonly ok: true;
      readonly handedOff: true;
      readonly epoch: number;
      readonly holder: DesktopLockHolder;
    }
  | { readonly ok: true; readonly handedOff: false; readonly reason: string }
  | { readonly ok: false; readonly code: string; readonly message: string };

/**
 * Rewrites the held record to a successor holder without moving the kernel
 * claim. Optional: an addon built before the handoff export leaves the record
 * naming the acquiring session.
 */
export type DesktopLockHandoffCall = (
  sessionId: string,
  hostId: string,
  brokerInstance: string,
  generation: number,
  leaseId: string,
  wallNowMs: number,
) => DesktopLockHandoff;

/** Optional per-login desktop lock exported by a lock-capable addon. */
export interface DesktopLockBinding {
  acquire(
    scope: string,
    sessionId: string,
    hostId: string,
    brokerInstance: string,
    generation: number,
    wallNowMs: number,
    leaseId?: string,
  ): DesktopLockAcquireResult;
  status(scope: string, display?: string): DesktopLockStatus;
  release(): DesktopLockRelease;
  handoff?: DesktopLockHandoffCall;
  /** Present only when the addon reports the process login/display identity. */
  identity?(display?: string): DesktopLockIdentityResult;
}

/** Captures the optional desktop lock only when all three exports exist. */
export function captureDesktopLock(
  candidate: Record<string, unknown>,
): DesktopLockBinding | undefined {
  const acquire = candidate['desktopLockAcquire'];
  const status = candidate['desktopLockStatus'];
  const release = candidate['desktopLockRelease'];
  if (
    typeof acquire !== 'function' ||
    typeof status !== 'function' ||
    typeof release !== 'function'
  )
    return undefined;
  const handoff = candidate['desktopLockHandoff'];
  const identity = candidate['desktopLockIdentity'];
  return Object.freeze({
    acquire: (...args: Parameters<DesktopLockBinding['acquire']>) =>
      (acquire as (...values: unknown[]) => DesktopLockAcquireResult).apply(
        candidate,
        args,
      ),
    status: (...args: Parameters<DesktopLockBinding['status']>) =>
      (status as (...values: unknown[]) => DesktopLockStatus).apply(
        candidate,
        args,
      ),
    release: () =>
      (release as (...values: unknown[]) => DesktopLockRelease).apply(
        candidate,
        [],
      ),
    ...(typeof handoff === 'function'
      ? {
          handoff: (...args: Parameters<DesktopLockHandoffCall>) =>
            (handoff as (...values: unknown[]) => DesktopLockHandoff).apply(
              candidate,
              args,
            ),
        }
      : {}),
    ...(typeof identity === 'function'
      ? {
          identity: (display?: string) =>
            (
              identity as (...values: unknown[]) => DesktopLockIdentityResult
            ).apply(candidate, display === undefined ? [] : [display]),
        }
      : {}),
  });
}

/** Result of protecting one directory tree through the native bootstrap. */
export type SecureDirectoryResult =
  | { readonly ok: true; readonly entries: number }
  | { readonly ok: false; readonly code: string; readonly message: string };

/** Protects one directory tree in place and reports the verified entry count. */
export type SecureDirectoryCall = (path: string) => SecureDirectoryResult;

/** Result of a read-only native owner/DACL writer-policy verification. */
export type VerifyPrivatePathResult =
  | { readonly ok: true }
  | { readonly ok: false; readonly code: string; readonly message: string };

/** Verifies one existing file or directory without modifying anything. */
export type VerifyPrivatePathCall = (path: string) => VerifyPrivatePathResult;

/** Captures the optional verifyPrivatePath export of a provisioned addon. */
export function captureVerifyPrivatePath(
  candidate: Record<string, unknown>,
): VerifyPrivatePathCall | undefined {
  const verify = candidate['verifyPrivatePath'];
  if (typeof verify !== 'function') return undefined;
  return (path: string) =>
    (verify as (...values: unknown[]) => VerifyPrivatePathResult).apply(
      candidate,
      [path],
    );
}

/** Captures the optional secureDirectory export of a provisioned addon. */
export function captureSecureDirectory(
  candidate: Record<string, unknown>,
): SecureDirectoryCall | undefined {
  const secure = candidate['secureDirectory'];
  if (typeof secure !== 'function') return undefined;
  return (path: string) =>
    (secure as (...values: unknown[]) => SecureDirectoryResult).apply(
      candidate,
      [path],
    );
}

/**
 * One read-only process snapshot. The addon answers synchronously with a
 * JSON envelope, so no worker round-trip or async env work is involved.
 */
export type ProcessTreeSnapshotCall = (specJson: string) => string;

/** Captures the optional process-tree export of a provisioned addon. */
export function captureProcessTree(
  candidate: Record<string, unknown>,
): ProcessTreeSnapshotCall | undefined {
  const snapshot = candidate['processTreeSnapshot'];
  if (typeof snapshot !== 'function') return undefined;
  return (specJson: string) =>
    (snapshot as (text: string) => unknown).apply(candidate, [
      specJson,
    ]) as string;
}

/**
 * Open-handle count of the live process with exactly this identity
 * (`createdAt` in Unix milliseconds, as a process snapshot reports it), or
 * `null` when it cannot be opened, the identity does not match, or the
 * platform has no owned observation yet.
 */
export type ProcessHandleCountCall = (query: {
  readonly pid: number;
  readonly createdAt: number;
}) => number | null;

/** Captures the optional handle-count export of a provisioned addon. */
export function captureProcessHandleCount(
  candidate: Record<string, unknown>,
): ProcessHandleCountCall | undefined {
  const count = candidate['processHandleCount'];
  if (typeof count !== 'function') return undefined;
  return (query) => {
    const value = (count as (input: unknown) => unknown).apply(candidate, [
      { pid: query.pid, createdAt: query.createdAt },
    ]);
    return typeof value === 'number' && Number.isSafeInteger(value)
      ? value
      : null;
  };
}

let installedHandleCount: ProcessHandleCountCall | undefined;

/**
 * The handle-count call of the most recently loaded addon. The call is
 * stateless and identity-checked, so any loaded addon answers it the same way.
 */
export function processHandleCount(): ProcessHandleCountCall | undefined {
  return installedHandleCount;
}

export interface NativeOwnershipBinding {
  claimWorker(input: OwnershipClaimInput): OwnershipResult;
  startWorker(token: string): OwnershipResult;
  revoke(token: string): OwnershipSnapshot | null;
  snapshot(token: string): OwnershipSnapshot | null;
  close(token: string): Promise<OwnershipSnapshot> | null;
  subscribe(
    listener: (token: string, snapshot: OwnershipSnapshot) => void,
  ): number;
  unsubscribe(subscription: number): void;
  stats(): OwnershipStats;
  build: OwnershipBuildInfo;
  /**
   * Confirms the worker hello the broker read first on the control connection.
   * Present only on a Unix addon, where the broker owns the transport; Windows
   * reads its hello on the inherited ownership channel instead.
   */
  confirmHello?(token: string, line: string): OwnershipResult;
  monotonicMillis(): number;
  /** Present only when the addon exports the optional desktop lock. */
  desktopLock?: DesktopLockBinding;
  /** Present only when the addon exports the read-only process snapshot. */
  processTreeSnapshot?: ProcessTreeSnapshotCall;
  /** Present only when the addon exports the identity-checked handle count. */
  processHandleCount?: ProcessHandleCountCall;
  /** Present only when the addon exports verified directory protection. */
  secureDirectory?: SecureDirectoryCall;
  /** Present only when the addon exports read-only path verification. */
  verifyPrivatePath?: VerifyPrivatePathCall;
}

export interface OwnershipBootstrap {
  readonly kind: 'native';
  readonly build: OwnershipBuildInfo;
  readonly manifest: NativeOwnershipManifest;
  readonly workerPath: string;
  /**
   * Present only when an unqualified target was loaded from the explicit
   * development root; a qualified load leaves it absent.
   */
  readonly qualification?: 'development-unqualified';
  claim(input: OwnershipClaimInput): OwnershipResult;
  start(token: string): OwnershipResult;
  revoke(token: string): OwnershipSnapshot | null;
  snapshot(token: string): OwnershipSnapshot | null;
  /**
   * Requests teardown and resolves with the current snapshot. The snapshot is
   * terminal when cleanup is proved; otherwise it reports the pending closing
   * state so the caller reconciles instead of assuming completion. `null` means
   * the token is unknown.
   */
  close(token: string): Promise<OwnershipSnapshot> | null;
  subscribe(
    listener: (token: string, snapshot: OwnershipSnapshot) => void,
  ): () => void;
  stats(): OwnershipStats;
  /**
   * Confirms the worker hello the broker read first on the control connection.
   * Absent for a transport whose addon read the hello itself.
   */
  confirmHello?(token: string, line: string): OwnershipResult;
  /** Sleep-inclusive native monotonic clock, used to anchor operation deadlines. */
  monotonicMillis(): number;
  /** Optional cross-process desktop lock bound by the addon. */
  desktopLock?: DesktopLockBinding;
  /** Optional read-only process snapshot served by the addon itself. */
  processTreeSnapshot?: ProcessTreeSnapshotCall;
  /** Optional identity-checked open-handle count served by the addon itself. */
  processHandleCount?: ProcessHandleCountCall;
  /** Optional verified private-directory protection served by the addon itself. */
  secureDirectory?: SecureDirectoryCall;
  /** Optional read-only owner/DACL verification served by the addon itself. */
  verifyPrivatePath?: VerifyPrivatePathCall;
}

export type OwnershipBootstrapResult =
  | { available: true; bootstrap: OwnershipBootstrap }
  | { available: false; reason: string; detail?: string };

// A native addon is not an ES module, so a module-scoped loader is the only way
// to load it lazily; nothing is required at import time.
const requireAddon = createRequire(import.meta.url);

let cached: OwnershipBootstrapResult | null = null;

function deepFreeze<T>(value: T): T {
  if (typeof value === 'object' && value !== null && !Object.isFrozen(value)) {
    for (const nested of Object.values(value as Record<string, unknown>)) {
      deepFreeze(nested);
    }
    Object.freeze(value);
  }
  return value;
}

function freezeSnapshot(
  snapshot: OwnershipSnapshot | null,
): OwnershipSnapshot | null {
  return snapshot === null ? null : deepFreeze(snapshot);
}

const REQUIRED_METHODS = [
  'claimWorker',
  'startWorker',
  'revoke',
  'snapshot',
  'close',
  'subscribe',
  'unsubscribe',
  'stats',
  'monotonicMillis',
] as const;

/** The addon reports its build OS in its own spelling: windows, macos, linux. */
export function addonTargetForPlatform(target: string): string {
  if (target === 'win32') return 'windows';
  if (target === 'darwin') return 'macos';
  return target;
}

/**
 * Rejects an addon that does not expose the frozen control surface or whose own
 * build identity disagrees with the provisioned manifest. A mismatched pair is a
 * capability result, never a delayed TypeError at the first call.
 */
function validateBinding(
  value: unknown,
  manifest: NativeOwnershipManifest,
):
  | { ok: true; binding: NativeOwnershipBinding }
  | { ok: false; detail: string } {
  if (typeof value !== 'object' || value === null) {
    return { ok: false, detail: 'the addon exported no binding object' };
  }
  const candidate = value as Record<string, unknown>;
  for (const name of REQUIRED_METHODS) {
    if (typeof candidate[name] !== 'function') {
      return { ok: false, detail: `the addon is missing ${name}` };
    }
  }
  const build = candidate['build'];
  if (typeof build !== 'object' || build === null) {
    return { ok: false, detail: 'the addon reported no build identity' };
  }
  const identity = build as Partial<OwnershipBuildInfo>;
  const expectedTarget = addonTargetForPlatform(manifest.target);
  if (identity.target !== expectedTarget) {
    return {
      ok: false,
      detail: `addon target ${String(identity.target)} does not match ${manifest.target}`,
    };
  }
  if (identity.arch !== manifest.arch) {
    return {
      ok: false,
      detail: `addon arch ${String(identity.arch)} does not match ${manifest.arch}`,
    };
  }
  if (identity.version !== manifest.buildVersion) {
    return {
      ok: false,
      detail: `addon version ${String(identity.version)} does not match ${manifest.buildVersion}`,
    };
  }
  if (
    typeof identity.nodeApiFloor !== 'number' ||
    identity.nodeApiFloor > manifest.nodeApiFloor
  ) {
    return {
      ok: false,
      detail: 'addon Node-API floor exceeds the manifest floor',
    };
  }
  const binding = candidate as unknown as NativeOwnershipBinding;
  const desktopLock = captureDesktopLock(candidate);
  if (desktopLock !== undefined) binding.desktopLock = desktopLock;
  const processTree = captureProcessTree(candidate);
  if (processTree !== undefined) binding.processTreeSnapshot = processTree;
  const handleCount = captureProcessHandleCount(candidate);
  if (handleCount !== undefined) binding.processHandleCount = handleCount;
  const secureDirectory = captureSecureDirectory(candidate);
  if (secureDirectory !== undefined) binding.secureDirectory = secureDirectory;
  const verifyPrivatePath = captureVerifyPrivatePath(candidate);
  if (verifyPrivatePath !== undefined)
    binding.verifyPrivatePath = verifyPrivatePath;
  if (
    manifest.target === 'win32' &&
    (secureDirectory === undefined || verifyPrivatePath === undefined)
  ) {
    return {
      ok: false,
      detail: 'the addon is missing secureDirectory or verifyPrivatePath',
    };
  }
  return { ok: true, binding };
}

/**
 * One native listener per binding, fanned out to every wrapper subscriber.
 *
 * The addon's `subscribe` replaces an existing listener, so two wrappers that
 * subscribed directly would silently steal each other's notifications. The
 * shared listener also keeps `has_listener` true while any wrapper is
 * subscribed, which is what makes `close` register a deferred instead of
 * resolving immediately with a still-closing snapshot.
 *
 * The native subscription is removed when the last wrapper unsubscribes, so an
 * idle binding keeps its unref'd TSFN out of the loop and the process can exit.
 */
interface BindingFanout {
  readonly subscription: number;
  readonly listeners: OwnershipListener[];
}

export type OwnershipListener = Parameters<OwnershipBootstrap['subscribe']>[0];

const fanouts = new WeakMap<NativeOwnershipBinding, BindingFanout>();

function subscribeBinding(
  binding: NativeOwnershipBinding,
  listener: OwnershipListener,
): () => void {
  let fanout = fanouts.get(binding);
  if (fanout === undefined) {
    const listeners: OwnershipListener[] = [];
    const subscription = binding.subscribe((token, snapshot) => {
      const frozen = deepFreeze(snapshot);
      for (const current of [...listeners]) {
        try {
          current(token, frozen);
        } catch {
          // A throwing subscriber never breaks the other subscribers.
        }
      }
    });
    fanout = { subscription, listeners };
    fanouts.set(binding, fanout);
  }
  fanout.listeners.push(listener);
  let active = true;
  return () => {
    if (!active) {
      return;
    }
    active = false;
    const current = fanouts.get(binding);
    if (current === undefined) {
      return;
    }
    const index = current.listeners.indexOf(listener);
    if (index >= 0) {
      current.listeners.splice(index, 1);
    }
    if (current.listeners.length === 0) {
      fanouts.delete(binding);
      binding.unsubscribe(current.subscription);
    }
  };
}

/** Wraps one validated native binding behind the frozen seam. */
export function wrapOwnershipBinding(
  binding: NativeOwnershipBinding,
  manifest: NativeOwnershipManifest,
  workerPath: string,
  qualification: NativeOwnershipQualification = 'qualified',
): OwnershipBootstrap {
  const confirmHello = binding.confirmHello;
  return {
    kind: 'native',
    build: binding.build,
    manifest,
    workerPath,
    ...(qualification === 'development-unqualified'
      ? { qualification: 'development-unqualified' as const }
      : {}),
    claim: (input) => binding.claimWorker(input),
    start: (token) => binding.startWorker(token),
    revoke: (token) => freezeSnapshot(binding.revoke(token)),
    snapshot: (token) => freezeSnapshot(binding.snapshot(token)),
    close: (token) => {
      const pending = binding.close(token);
      return pending === null
        ? null
        : pending.then((snapshot) => deepFreeze(snapshot));
    },
    subscribe: (listener) => subscribeBinding(binding, listener),
    stats: () => binding.stats(),
    ...(confirmHello === undefined
      ? {}
      : {
          confirmHello: (token: string, line: string) =>
            confirmHello(token, line),
        }),
    monotonicMillis: () => binding.monotonicMillis(),
    ...(binding.desktopLock === undefined
      ? {}
      : { desktopLock: binding.desktopLock }),
    ...(binding.processTreeSnapshot === undefined
      ? {}
      : { processTreeSnapshot: binding.processTreeSnapshot }),
    ...(binding.processHandleCount === undefined
      ? {}
      : { processHandleCount: binding.processHandleCount }),
    ...(binding.secureDirectory === undefined
      ? {}
      : { secureDirectory: binding.secureDirectory }),
    ...(binding.verifyPrivatePath === undefined
      ? {}
      : { verifyPrivatePath: binding.verifyPrivatePath }),
  };
}

/**
 * Loads and wraps the provisioned addon.
 *
 * Repeated calls reuse the first result. The module never compiles or downloads
 * artifacts, and a missing or mismatched artifact returns `available:false`.
 */
export function loadOwnershipBootstrap(
  options: { root?: string } = {},
): OwnershipBootstrapResult {
  if (cached !== null && options.root === undefined) {
    return cached;
  }
  const resolution: NativeOwnershipResolution = resolveNativeOwnership(
    options.root === undefined ? {} : { root: options.root },
  );
  if (!resolution.available) {
    const unavailable: OwnershipBootstrapResult = {
      available: false,
      reason: resolution.reason,
      detail: resolution.detail,
    };
    if (options.root === undefined) {
      cached = unavailable;
    }
    return unavailable;
  }

  let exportsValue: unknown;
  try {
    exportsValue = requireAddon(resolution.artifact.addonPath);
  } catch (error) {
    const unavailable: OwnershipBootstrapResult = {
      available: false,
      reason: 'addon-load-failed',
      detail: error instanceof Error ? error.message : String(error),
    };
    if (options.root === undefined) {
      cached = unavailable;
    }
    return unavailable;
  }

  const validated = validateBinding(exportsValue, resolution.artifact.manifest);
  if (!validated.ok) {
    const unavailable: OwnershipBootstrapResult = {
      available: false,
      reason: 'binding-mismatch',
      detail: validated.detail,
    };
    if (options.root === undefined) {
      cached = unavailable;
    }
    return unavailable;
  }
  const binding = validated.binding;

  const bootstrap = wrapOwnershipBinding(
    binding,
    resolution.artifact.manifest,
    resolution.artifact.workerPath,
    resolution.artifact.qualification,
  );

  if (bootstrap.processHandleCount !== undefined) {
    installedHandleCount = bootstrap.processHandleCount;
  }
  const result: OwnershipBootstrapResult = { available: true, bootstrap };
  if (options.root === undefined) {
    cached = result;
  }
  return result;
}
