/**
 * @license
 * SPDX-License-Identifier: Apache-2.0
 */

/**
 * Kernel-realm desktop bridge and CUA gate.
 *
 * The host owns the one active lease reference for this kernel and correlates
 * bridge calls with the manager. The gate wraps the SDK facade so every action
 * and observation is admitted against that lease first. Nothing here drives the
 * desktop; a refused admission never reaches the SDK.
 *
 * All bindings are captured by the caller before user code runs: `send` and the
 * intrinsic constructors below are module-locals, and the returned objects are
 * frozen.
 */

const intrinsicError = Error;
const intrinsicObjectFreeze = Object.freeze;
const intrinsicObjectGetOwnPropertyNames = Object.getOwnPropertyNames;
const intrinsicObjectGetPrototypeOf = Object.getPrototypeOf;
const intrinsicObjectPrototype = Object.prototype;
const intrinsicSetTimeout = globalThis.setTimeout;
const intrinsicClearTimeout = globalThis.clearTimeout;
const intrinsicWeakMap = WeakMap;
const intrinsicReflectGet = Reflect.get;
const intrinsicReflectApply = Reflect.apply;
const intrinsicMathMax = Math.max;
const intrinsicArrayIsArray = Array.isArray;
const intrinsicObjectHasOwn = Object.hasOwn;
const intrinsicPromiseResolve = Promise.resolve.bind(Promise);
const intrinsicPromiseReject = Promise.reject.bind(Promise);

function desktopError(code, message, extra) {
  const error = new intrinsicError(message);
  error.code = code;
  if (extra && typeof extra === 'object') Object.assign(error, extra);
  return error;
}

/** How far past its own deadline the kernel keeps waiting for the manager. */
const WAIT_MARGIN_MS = 5_000;

/** The wait the manager may legitimately spend before answering this call. */
function managerWaitMs(method, payload) {
  if (method !== 'acquire' && method !== 'pause') return 0;
  const deadline =
    payload !== null && typeof payload === 'object' ? payload.deadlineMs : 0;
  return typeof deadline === 'number' && deadline > 0 && deadline < Infinity
    ? deadline
    : 0;
}

export function createDesktopHost(send, timeoutMs = 15_000) {
  const pending = new Map();
  /** Acquires this kernel stopped waiting for; a late grant is given back. */
  const abandoned = new Set();
  let nextCall = 1;
  let activeLease = null;
  let disposed = false;
  function frame(callId, method, payload) {
    send({
      type: 'desktopCall',
      callId,
      method,
      payload: JSON.stringify(payload === undefined ? {} : payload),
    });
  }
  /**
   * Stop waiting for one acquire. The manager aborts its wait, so it is never
   * granted; a grant already on its way is released when it arrives.
   */
  function abandon(callId) {
    abandoned.add(callId);
    try {
      frame(String(nextCall++), 'abandon', { callId });
    } catch {
      // A closed bridge ends the manager's wait with the kernel.
    }
  }
  /**
   * One correlated bridge call. A call that waits on the manager (an acquire or
   * pause with `deadlineMs`) is never given up before that deadline plus a
   * margin, so the kernel and the manager cannot disagree about its outcome. An
   * acquire also ends when `signal` aborts, as when its cell is cancelled.
   */
  function call(method, payload, signal) {
    if (disposed)
      return Promise.reject(
        desktopError('CAPABILITY_UNAVAILABLE', 'The desktop bridge is closed.'),
      );
    if (signal !== undefined && signal.aborted)
      return Promise.reject(
        desktopError(
          'DEADLINE_EXPIRED',
          'The desktop request was cancelled before it was sent.',
        ),
      );
    const callId = String(nextCall++);
    const limit = intrinsicMathMax(
      timeoutMs,
      managerWaitMs(method, payload) + WAIT_MARGIN_MS,
    );
    return new Promise((resolve, reject) => {
      const giveUp = (error) => {
        const entry = pending.get(callId);
        if (entry === undefined) return;
        pending.delete(callId);
        entry.cleanup();
        if (method === 'acquire') abandon(callId);
        reject(error);
      };
      const onAbort = () =>
        giveUp(
          desktopError(
            'DEADLINE_EXPIRED',
            'The desktop request was cancelled; nothing was granted.',
          ),
        );
      const timer = intrinsicSetTimeout(
        () =>
          giveUp(
            desktopError(
              'DEADLINE_EXPIRED',
              'The desktop bridge did not answer in time.',
              { retryable: true },
            ),
          ),
        limit,
      );
      if (typeof timer.unref === 'function') timer.unref();
      pending.set(callId, {
        resolve,
        reject,
        cleanup: () => {
          intrinsicClearTimeout(timer);
          signal?.removeEventListener('abort', onAbort);
        },
      });
      signal?.addEventListener('abort', onAbort, { once: true });
      try {
        frame(callId, method, payload);
      } catch {
        pending.get(callId)?.cleanup();
        pending.delete(callId);
        reject(
          desktopError(
            'CAPABILITY_UNAVAILABLE',
            'The desktop bridge is unavailable.',
          ),
        );
      }
    });
  }
  function handleResult(message) {
    const entry = pending.get(message.callId);
    if (entry === undefined) {
      if (!abandoned.delete(message.callId)) return;
      const late = message.result;
      // Nobody waits for this grant any more: give it straight back, so no
      // lease outlives the request that asked for it.
      if (
        late !== null &&
        typeof late === 'object' &&
        late.ok === true &&
        late.value !== null &&
        typeof late.value === 'object' &&
        typeof late.value.leaseId === 'string'
      )
        void call('release', { leaseId: late.value.leaseId }).catch(
          () => undefined,
        );
      return;
    }
    pending.delete(message.callId);
    entry.cleanup();
    const result = message.result;
    if (result !== null && typeof result === 'object' && result.ok === true) {
      entry.resolve(result.value);
      return;
    }
    const failure = result && typeof result === 'object' ? result.error : null;
    entry.reject(
      desktopError(
        failure && typeof failure.code === 'string' ? failure.code : 'INTERNAL',
        failure && typeof failure.message === 'string'
          ? failure.message
          : 'The desktop call failed.',
        failure && typeof failure === 'object'
          ? {
              ...(failure.retryable === true ? { retryable: true } : {}),
              ...(typeof failure.retryAfterMs === 'number'
                ? { retryAfterMs: failure.retryAfterMs }
                : {}),
              ...(typeof failure.capability === 'string'
                ? { capability: failure.capability }
                : {}),
              ...(typeof failure.certainty === 'string'
                ? { certainty: failure.certainty }
                : {}),
            }
          : undefined,
      ),
    );
  }
  /**
   * Track the one lease this kernel may drive. A handoff grants the successor
   * session's kernel its lease value only through that kernel's own status or
   * renew reply: a non-holder view never carries a usable `leaseId`, so the
   * adoption below cannot be borrowed from someone else's record.
   */
  async function invoke(method, payload, options) {
    // Only an acquire may be abandoned: any other call's reply still updates
    // the lease this kernel tracks, even after its cell was cancelled.
    const value = await call(
      method,
      payload,
      method === 'acquire' ? options?.signal : undefined,
    );
    if (method === 'acquire' || method === 'handoff' || method === 'renew')
      activeLease = value;
    else if (method === 'status') {
      const holder =
        value === null || typeof value !== 'object' ? null : value.holder;
      activeLease =
        holder !== null &&
        typeof holder === 'object' &&
        typeof holder.leaseId === 'string' &&
        holder.leaseId !== ''
          ? holder
          : null;
    } else if (method === 'release' || method === 'pause') activeLease = null;
    return value;
  }
  function activeLeaseId() {
    return activeLease !== null && typeof activeLease.leaseId === 'string'
      ? activeLease.leaseId
      : null;
  }
  /** The live lease's id and epoch: what an observation is stamped and fenced with. */
  function activeLeaseStamp() {
    const leaseId = activeLeaseId();
    if (leaseId === null) return null;
    return {
      leaseId,
      epoch: typeof activeLease.epoch === 'string' ? activeLease.epoch : '',
    };
  }
  async function settle(leaseId) {
    try {
      await call('settleAction', { leaseId });
    } catch {
      // A lost settle only over-reports in-flight; it never grants access.
    }
  }
  function dispose() {
    disposed = true;
    activeLease = null;
    abandoned.clear();
    for (const [callId, entry] of pending) {
      entry.cleanup();
      entry.reject(
        desktopError('CAPABILITY_UNAVAILABLE', 'The desktop bridge is closed.'),
      );
      pending.delete(callId);
    }
  }
  return intrinsicObjectFreeze({
    invoke,
    handleResult,
    activeLeaseId,
    activeLeaseStamp,
    settle,
    dispose,
  });
}

const DESKTOP_CAPABILITY = {
  getScreenshot: 'io.desktop.screenshot',
  getAXState: 'io.desktop.accessibility',
  getAXStateAndScreenshot: 'io.desktop.accessibility',
};

const APP_CAPABILITY = {
  getScreenshot: 'io.desktop.screenshot',
  getAXState: 'io.desktop.accessibility',
  getAXStateAndScreenshot: 'io.desktop.accessibility',
};

function capabilityFor(name, table) {
  return table[name] ?? 'io.desktop.input';
}

function requireLease(host, subject) {
  const leaseId = host.activeLeaseId();
  if (leaseId === null)
    throw desktopError(
      'CAPABILITY_UNAVAILABLE',
      `Acquire a desktop lease before using ${subject}.`,
      { capability: 'io.desktop.lease' },
    );
  return leaseId;
}

/** The coordinator's observation generation at admission, when it reports one. */
function observationOf(admitted) {
  return admitted !== null &&
    typeof admitted === 'object' &&
    typeof admitted.observation === 'number'
    ? admitted.observation
    : undefined;
}

function leaseKey(stamp) {
  return stamp === null ? null : `${stamp.leaseId} ${stamp.epoch}`;
}

function isObservation(capability) {
  return (
    capability === 'io.desktop.accessibility' ||
    capability === 'io.desktop.screenshot'
  );
}

/**
 * Snapshot text carries the epoch it was observed under and when. The kernel
 * supplies the clock; a gate built without one returns observations unchanged.
 */
function stampObservation(value, stamp, observedAt) {
  if (typeof value !== 'string' || stamp === null) return value;
  if (typeof observedAt !== 'function') return value;
  return `[desktop epoch ${stamp.epoch} observed ${observedAt()}]\n${value}`;
}

/** An app call names an element by index, directly or as `{ element }`. */
function carriesElement(args) {
  if (typeof args[0] === 'number') return true;
  for (const arg of args)
    if (
      arg !== null &&
      typeof arg === 'object' &&
      !intrinsicArrayIsArray(arg) &&
      intrinsicObjectHasOwn(arg, 'element')
    )
      return true;
  return false;
}

function staleReference() {
  return desktopError(
    'ARGUMENT_INVALID',
    'This element reference came from an observation under an earlier desktop lease or epoch; observe the app again before acting on it.',
    { dimension: 'element' },
  );
}

/** Start one admitted native call and hand its terminal promise to the kernel. */
function dispatch(barrier, fn, that, args) {
  let pending;
  try {
    pending = intrinsicPromiseResolve(intrinsicReflectApply(fn, that, args));
  } catch (error) {
    pending = intrinsicPromiseReject(error);
  }
  if (typeof barrier === 'function') {
    try {
      barrier(pending);
    } catch {
      // A barrier only delays cancellation; it never changes the call.
    }
  }
  return pending;
}

/**
 * Copy one object's whole reachable surface into a frozen gated twin.
 *
 * Reflection is part of that surface. A `Proxy` over the real object still
 * answers `getOwnPropertyDescriptor` and `getPrototypeOf` with the raw function
 * or the raw prototype, which hands an ungated call back to the caller, so the
 * twin is a plain object that holds only gated values. Methods are collected
 * from the whole prototype chain because SDK handles keep theirs there, each
 * runs with `this` bound to the real instance, and `seen` gives every reachable
 * object one stable twin.
 */
function copyGated(value, wrapCall, wrapNested, seen) {
  const cached = seen.get(value);
  if (cached !== undefined) return cached;
  const guarded = {};
  seen.set(value, guarded);
  const keys = new Set();
  let cursor = value;
  while (cursor !== null && cursor !== intrinsicObjectPrototype) {
    for (const key of intrinsicObjectGetOwnPropertyNames(cursor))
      if (key !== 'constructor') keys.add(key);
    cursor = intrinsicObjectGetPrototypeOf(cursor);
  }
  for (const key of keys) {
    let current;
    try {
      current = intrinsicReflectGet(value, key, value);
    } catch {
      continue;
    }
    if (typeof current === 'function')
      guarded[key] = wrapCall(key, current, value);
    else if (current !== null && typeof current === 'object')
      guarded[key] = wrapNested(current);
    else guarded[key] = current;
  }
  return intrinsicObjectFreeze(guarded);
}

/**
 * Wrap one facade object so each function is admitted against the live lease.
 * `classify(name, args)` chooses the capability the manager must confirm.
 *
 * With a `fence`, the facade is an app handle whose element references belong
 * to the lease and epoch that observed them: an observation records that
 * lease, and a call carrying an element reference is refused under any other.
 */
function wrapFacade(target, host, invoke, classify, options) {
  if (target === null || typeof target !== 'object') return target;
  const fence = options.fence;
  const seen = new intrinsicWeakMap();
  const nested = (value) => {
    if (typeof value.then === 'function') return value;
    if (intrinsicArrayIsArray(value)) return value.map(nested);
    return copyGated(value, call, nested, seen);
  };
  const call =
    (key, value, that) =>
    async (...args) => {
      const leaseId = requireLease(host, 'Computer Use');
      const stamp = host.activeLeaseStamp();
      const capability = classify(key, args);
      const element = fence !== undefined && carriesElement(args);
      if (element && fence.observedUnder !== leaseKey(stamp))
        throw staleReference();
      // The coordinator refuses the reference if input outside the lease
      // arrived after the observation it came from.
      const admitted = await invoke('admitAction', {
        leaseId,
        capability,
        ...(element && fence.observation !== undefined
          ? { observation: fence.observation }
          : {}),
      });
      try {
        const result = await dispatch(options.barrier, value, that, args);
        if (!isObservation(capability)) return result;
        if (fence !== undefined) {
          fence.observedUnder = leaseKey(stamp);
          fence.observation = observationOf(admitted);
        }
        return stampObservation(result, stamp, options.observedAt);
      } finally {
        void host.settle(leaseId);
      }
    };
  return copyGated(target, call, nested, seen);
}

/**
 * Wrap one browser facade value so every reachable call is admitted first.
 *
 * Getters and prototype methods are copied as gated functions, anything a call
 * returns is wrapped again before the caller can reach it, and promises are
 * returned as they are (their result is wrapped after `await`). Arrays are
 * copied element by element because an inventory array can hold handles. The
 * per-facade `seen` map gives every reachable object one stable twin.
 */
function gateBrowserValue(value, host, invoke, seen, barrier) {
  if (value === null || typeof value !== 'object') return value;
  if (typeof value.then === 'function') return value;
  const nested = (entry) =>
    gateBrowserValue(entry, host, invoke, seen, barrier);
  if (intrinsicArrayIsArray(value)) return value.map(nested);
  const call =
    (key, current, that) =>
    async (...args) => {
      const leaseId = requireLease(host, 'browser automation');
      await invoke('admitAction', {
        leaseId,
        capability: 'io.desktop.browser',
      });
      try {
        return gateBrowserValue(
          await dispatch(barrier, current, that, args),
          host,
          invoke,
          seen,
          barrier,
        );
      } finally {
        void host.settle(leaseId);
      }
    };
  return copyGated(value, call, nested, seen);
}

/**
 * Gate the Computer Use facade behind the desktop lease.
 *
 * `options.barrier(promise)` receives every admitted native call, so the kernel
 * can hold a cancelled cell open until that call reaches a known final state;
 * a call that never does is torn down with its kernel and reported uncertain.
 * `options.observedAt()` returns the observation time stamped on snapshots.
 */
export function gateCua(cua, host, invoke, options = {}) {
  if (cua === null || typeof cua !== 'object') return cua;
  const barrier = options.barrier;
  const observedAt = options.observedAt;
  const guarded = {};
  const browserHandles = new intrinsicWeakMap();
  for (const key of intrinsicObjectGetOwnPropertyNames(cua)) {
    const value = cua[key];
    if (key === 'desktop' && value && typeof value === 'object') {
      guarded.desktop = wrapFacade(
        value,
        host,
        invoke,
        (name) => capabilityFor(name, DESKTOP_CAPABILITY),
        { barrier, observedAt },
      );
      continue;
    }
    if (key === 'getApp' && typeof value === 'function') {
      guarded.getApp = async (...args) => {
        const leaseId = requireLease(host, 'Computer Use');
        const stamp = host.activeLeaseStamp();
        const admitted = await invoke('admitAction', {
          leaseId,
          capability: 'io.desktop.apps',
        });
        let handle;
        try {
          handle = await dispatch(barrier, value, cua, args);
        } finally {
          void host.settle(leaseId);
        }
        // Opening an app observes it, so its references start at this lease.
        const fence = {
          observedUnder: leaseKey(stamp),
          observation: observationOf(admitted),
        };
        return wrapFacade(
          handle,
          host,
          invoke,
          (name, args) => {
            const driver =
              name === 'call' && intrinsicArrayIsArray(args) ? args[0] : name;
            if (
              driver === 'get_ax_state' ||
              driver === 'get_ax_state_and_screenshot'
            )
              return 'io.desktop.accessibility';
            if (driver === 'get_screenshot') return 'io.desktop.screenshot';
            return capabilityFor(String(driver), APP_CAPABILITY);
          },
          { barrier, observedAt, fence },
        );
      };
      continue;
    }
    if (
      key === 'getBrowser' ||
      key === 'getTab' ||
      key === 'createBrowserTab'
    ) {
      guarded[key] = async (...args) => {
        const leaseId = requireLease(host, 'browser automation');
        await invoke('admitAction', {
          leaseId,
          capability: 'io.desktop.browser',
        });
        try {
          const result = await dispatch(barrier, value, cua, args);
          return gateBrowserValue(
            result,
            host,
            invoke,
            browserHandles,
            barrier,
          );
        } finally {
          void host.settle(leaseId);
        }
      };
      continue;
    }
    if (typeof value === 'function' && key !== 'rewriteDocumentation') {
      guarded[key] = async (...args) => {
        const leaseId = requireLease(host, 'Computer Use');
        const stamp = host.activeLeaseStamp();
        const capability =
          key === 'getState'
            ? 'io.desktop.accessibility'
            : capabilityFor(key, APP_CAPABILITY);
        await invoke('admitAction', { leaseId, capability });
        try {
          const result = await dispatch(barrier, value, cua, args);
          return isObservation(capability)
            ? stampObservation(result, stamp, observedAt)
            : result;
        } finally {
          void host.settle(leaseId);
        }
      };
      continue;
    }
    if (value !== null && typeof value === 'object')
      guarded[key] = wrapFacade(
        value,
        host,
        invoke,
        (name) => capabilityFor(name, APP_CAPABILITY),
        { barrier, observedAt },
      );
    else guarded[key] = value;
  }
  if (typeof cua.rewriteDocumentation === 'function')
    guarded.rewriteDocumentation = cua.rewriteDocumentation.bind(cua);
  if (typeof cua[Symbol.asyncDispose] === 'function')
    guarded[Symbol.asyncDispose] = cua[Symbol.asyncDispose].bind(cua);
  return intrinsicObjectFreeze(guarded);
}
