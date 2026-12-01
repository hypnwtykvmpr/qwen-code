/**
 * @license
 * SPDX-License-Identifier: Apache-2.0
 */

import { describe, expect, it, vi } from 'vitest';

// @ts-expect-error - the runtime module is plain ESM without declarations.
import { createDesktopHost, gateCua } from './desktop-host.mjs';

interface Sent {
  callId: string;
  method: string;
  payload: unknown;
}

function fakeManager() {
  const sent: Sent[] = [];
  const admitted: string[] = [];
  const control: { refuseAdmit: boolean; holder: unknown } = {
    refuseAdmit: false,
    holder: null,
  };
  let settleCalls = 0;
  const lease = { leaseId: 'lease.1', epoch: 'desktop.1' };
  const send = (frame: Sent) => {
    sent.push(frame);
    queueMicrotask(() => {
      const reply: Record<string, unknown> = { callId: frame.callId };
      if (frame.method === 'acquire' || frame.method === 'handoff')
        reply['result'] = { ok: true, value: lease };
      else if (frame.method === 'admitAction') {
        if (control.refuseAdmit) {
          reply['result'] = {
            ok: false,
            error: {
              code: 'OPERATION_NOT_OWNED',
              message:
                'The desktop lease is held by another session or does not exist.',
            },
          };
        } else {
          admitted.push(
            String(
              (JSON.parse(String(frame.payload)) as Record<string, unknown>)[
                'capability'
              ],
            ),
          );
          reply['result'] = { ok: true, value: { leaseId: lease.leaseId } };
        }
      } else if (frame.method === 'settleAction') {
        settleCalls += 1;
        reply['result'] = { ok: true, value: null };
      } else if (frame.method === 'release' || frame.method === 'pause')
        reply['result'] = { ok: true, value: { released: true } };
      else if (frame.method === 'status')
        reply['result'] = {
          ok: true,
          value: {
            state: control.holder === null ? 'free' : 'held',
            holder: control.holder,
            inFlightActions: 0,
          },
        };
      else reply['result'] = { ok: true, value: { state: 'free' } };
      host.handleResult(reply);
    });
  };
  const host = createDesktopHost(send);
  return {
    host,
    sent,
    admitted,
    control,
    settleCalls: () => settleCalls,
  };
}

describe('kernel desktop host', () => {
  it('correlates bridge calls and tracks the active lease', async () => {
    const manager = fakeManager();
    expect(manager.host.activeLeaseId()).toBeNull();
    const lease = await manager.host.invoke('acquire', { requestId: 'req-1' });
    expect(lease).toMatchObject({ leaseId: 'lease.1' });
    expect(manager.host.activeLeaseId()).toBe('lease.1');
    await manager.host.invoke('release', { leaseId: 'lease.1' });
    expect(manager.host.activeLeaseId()).toBeNull();
    expect(manager.sent.map((frame) => frame.method)).toEqual([
      'acquire',
      'release',
    ]);
  });

  it('gates CUA actions behind an admitted lease and settles each one', async () => {
    const manager = fakeManager();
    const calls: string[] = [];
    const cua = {
      desktop: {
        click: () => {
          calls.push('click');
          return Promise.resolve();
        },
        getScreenshot: () => {
          calls.push('screenshot');
          return Promise.resolve('shot');
        },
      },
      getState: () => {
        calls.push('state');
        return Promise.resolve('ax');
      },
      getApp: async () => {
        calls.push('getApp');
        return {
          name: 'Excel',
          call: () => {
            calls.push('app.call');
            return Promise.resolve({ text: 'ok', images: [] });
          },
        };
      },
      getBrowser: () => {
        calls.push('browser');
        return Promise.resolve('browser');
      },
      rewriteDocumentation: () => 'docs',
    };
    const guarded = gateCua(cua, manager.host, manager.host.invoke);

    await expect(guarded.desktop.click()).rejects.toMatchObject({
      code: 'CAPABILITY_UNAVAILABLE',
      capability: 'io.desktop.lease',
    });
    expect(calls).toEqual([]);

    await manager.host.invoke('acquire', { requestId: 'req-1' });
    await guarded.desktop.click();
    expect(calls).toEqual(['click']);
    expect(manager.admitted).toEqual(['io.desktop.input']);
    expect(manager.settleCalls()).toBe(1);

    await guarded.desktop.getScreenshot();
    await guarded.getState();
    expect(manager.admitted).toEqual([
      'io.desktop.input',
      'io.desktop.screenshot',
      'io.desktop.accessibility',
    ]);

    const app = await guarded.getApp('Excel');
    await app.call('get_ax_state', {});
    expect(manager.admitted.at(-1)).toBe('io.desktop.accessibility');

    // The browser facade is gated by the same lease as every desktop action.
    await guarded.getBrowser('Chrome');
    expect(calls).toContain('browser');
    expect(manager.admitted.at(-1)).toBe('io.desktop.browser');
    expect(guarded.rewriteDocumentation()).toBe('docs');
  });

  it('admits every reachable browser call and fences old handles', async () => {
    const manager = fakeManager();
    const calls: string[] = [];
    const page = {
      async click(selector: string) {
        calls.push(`page.click:${selector}`);
      },
      async screenshot() {
        calls.push('page.screenshot');
        return 'png';
      },
      locator() {
        return locator;
      },
    };
    const locator = {
      async fill(value: string) {
        calls.push(`locator.fill:${value}`);
      },
      async innerText() {
        calls.push('locator.innerText');
        return 'text';
      },
    };
    const tab = {
      async goto(url: string) {
        calls.push(`tab.goto:${url}`);
        return page;
      },
      async close() {
        calls.push('tab.close');
      },
      playwright: page,
    };
    const browser = {
      async documentation() {
        return 'docs';
      },
      tabs: {
        async list() {
          return [{ id: 't1', url: 'about:blank' }];
        },
        async get() {
          return tab;
        },
        async new() {
          return tab;
        },
      },
    };
    const cua = {
      getBrowser: async () => browser,
      getTab: async (reference: string) => {
        calls.push(`getTab:${reference}`);
        return tab;
      },
      createBrowserTab: async () => tab,
    };
    const guarded = gateCua(cua, manager.host, manager.host.invoke);

    for (const call of [
      () => guarded.getBrowser('Chrome'),
      () => guarded.getTab('t1'),
      () => guarded.createBrowserTab('Chrome', 'https://example.test'),
    ])
      await expect(call()).rejects.toMatchObject({
        code: 'CAPABILITY_UNAVAILABLE',
        capability: 'io.desktop.lease',
      });
    expect(calls).toEqual([]);

    await manager.host.invoke('acquire', { requestId: 'req-1' });
    const browserHandle = await guarded.getBrowser('Chrome');
    expect(await browserHandle.documentation()).toBe('docs');
    const tabs = await browserHandle.tabs.list();
    expect(tabs).toEqual([{ id: 't1', url: 'about:blank' }]);
    const tabHandle = await browserHandle.tabs.get('t1');
    const pageHandle = await tabHandle.goto('https://example.test');
    await pageHandle.click('#go');
    const locatorHandle = await tabHandle.playwright.locator();
    await locatorHandle.fill('hello');
    expect(calls).toEqual([
      'tab.goto:https://example.test',
      'page.click:#go',
      'locator.fill:hello',
    ]);
    for (const capability of manager.admitted)
      expect(capability).toBe('io.desktop.browser');

    // Walk every callable reachable from the returned graph without invoking
    // it, so the fence is proved on the whole surface rather than a sample.
    const collect = (
      value: unknown,
      path: string,
      out: Array<[string, () => Promise<unknown>]>,
      seen: Set<unknown>,
      depth: number,
    ): void => {
      if (depth === 0 || value === null || typeof value !== 'object') return;
      if (Array.isArray(value)) return;
      if (typeof (value as { then?: unknown }).then === 'function') return;
      if (seen.has(value)) return;
      seen.add(value);
      const keys = new Set<string>();
      let cursor: object | null = value as object;
      while (cursor !== null && cursor !== Object.prototype) {
        for (const key of Object.getOwnPropertyNames(cursor)) keys.add(key);
        cursor = Object.getPrototypeOf(cursor);
      }
      for (const key of keys) {
        if (key === 'constructor') continue;
        let current: unknown;
        try {
          current = (value as Record<string, unknown>)[key];
        } catch {
          continue;
        }
        const label = `${path}.${key}`;
        if (typeof current === 'function')
          out.push([
            label,
            async () =>
              (current as (...args: unknown[]) => Promise<unknown>).call(value),
          ]);
        else if (current !== null && typeof current === 'object')
          collect(current, label, out, seen, depth - 1);
      }
    };
    const reachable: Array<[string, () => Promise<unknown>]> = [];
    collect(browserHandle, 'browser', reachable, new Set(), 4);
    collect(tabHandle, 'tab', reachable, new Set(), 4);
    collect(pageHandle, 'page', reachable, new Set(), 4);
    collect(locatorHandle, 'locator', reachable, new Set(), 4);
    for (const label of [
      'browser.documentation',
      'browser.tabs.list',
      'browser.tabs.get',
      'tab.goto',
      'tab.close',
      'page.click',
      'page.locator',
      'locator.fill',
      'locator.innerText',
    ])
      expect(reachable.map(([entry]) => entry)).toContain(label);

    // Pause hands control back to the person: every old handle is fenced.
    await manager.host.invoke('pause', { requestId: 'p-1' });
    expect(manager.host.activeLeaseId()).toBeNull();
    const settled = calls.length;
    for (const [, call] of reachable)
      await expect(call()).rejects.toMatchObject({
        code: 'CAPABILITY_UNAVAILABLE',
        capability: 'io.desktop.lease',
      });
    expect(calls.length).toBe(settled);

    // A handoff moves the lease too: the old kernel keeps only the successor's
    // value, so the next call is re-admitted and a coordinator refusal (a
    // non-holder session) reaches the caller without touching the facade.
    await manager.host.invoke('acquire', { requestId: 'req-2' });
    const freshTab = await guarded.getTab('t2');
    await manager.host.invoke('handoff', {
      leaseId: 'lease.1',
      toSession: 's-b',
      requestId: 'h-1',
    });
    manager.control.refuseAdmit = true;
    const settledBeforeHandoffCall = calls.length;
    await expect(freshTab.close()).rejects.toMatchObject({
      code: 'OPERATION_NOT_OWNED',
    });
    expect(calls.length).toBe(settledBeforeHandoffCall);
  });

  it('adopts the lease its own session holds after a handoff', async () => {
    const manager = fakeManager();
    const calls: string[] = [];
    const guarded = gateCua(
      {
        desktop: {
          click: () => {
            calls.push('click');
            return Promise.resolve('ok');
          },
        },
        rewriteDocumentation: () => 'docs',
      },
      manager.host,
      manager.host.invoke,
    );
    manager.control.holder = { leaseId: 'lease.2', epoch: 'desktop.2' };
    // The successor session was handed the lease by another kernel, so the
    // first thing its own kernel sees is a status reply naming it the holder.
    await expect(guarded.desktop.click()).rejects.toMatchObject({
      code: 'CAPABILITY_UNAVAILABLE',
    });
    await manager.host.invoke('status', {});
    expect(manager.host.activeLeaseId()).toBe('lease.2');
    await guarded.desktop.click();
    expect(calls).toEqual(['click']);

    // A view that blanks the leaseId belongs to someone else, and adopting it
    // would let a stranger borrow the holder's authority.
    manager.control.holder = { leaseId: '', epoch: 'desktop.2' };
    await manager.host.invoke('status', {});
    expect(manager.host.activeLeaseId()).toBeNull();
    await expect(guarded.desktop.click()).rejects.toMatchObject({
      code: 'CAPABILITY_UNAVAILABLE',
    });
  });

  it('keeps no raw function reachable through a descriptor or a prototype', async () => {
    const manager = fakeManager();
    const calls: string[] = [];
    class Tabs {
      readonly browserId: string;
      constructor(browserId: string) {
        this.browserId = browserId;
      }
      async new(): Promise<string> {
        calls.push(`tabs.new:${this.browserId}`);
        return 'tab';
      }
      async list(): Promise<Array<{ id: string }>> {
        calls.push('tabs.list');
        return [{ id: 't1' }];
      }
    }
    class Browser {
      readonly tabs: Tabs;
      constructor() {
        this.tabs = new Tabs('b1');
      }
      documentation(): Promise<string> {
        calls.push('documentation');
        return Promise.resolve('docs');
      }
    }
    const guarded = gateCua(
      {
        getBrowser: async () => new Browser(),
        rewriteDocumentation: () => 'docs',
      },
      manager.host,
      manager.host.invoke,
    );
    await manager.host.invoke('acquire', { requestId: 'req-1' });
    const handle = await guarded.getBrowser('Chrome');

    // A prototype method of a class-shaped handle still runs, admitted.
    expect(await handle.documentation()).toBe('docs');
    const admittedBefore = manager.admitted.length;

    // Reflection is part of the surface: a descriptor must not hand back a raw
    // nested handle whose methods then run unadmitted.
    const descriptor = Object.getOwnPropertyDescriptor(handle, 'tabs');
    const nested = descriptor?.value as Tabs;
    expect(typeof nested.new).toBe('function');
    await expect(nested.new()).resolves.toBe('tab');
    expect(manager.admitted.length).toBe(admittedBefore + 1);
    expect(manager.admitted.at(-1)).toBe('io.desktop.browser');

    // Nor may the prototype answer with the raw method.
    const prototype = Object.getPrototypeOf(handle) as Record<string, unknown>;
    expect(prototype['documentation']).toBeUndefined();

    // The same descriptor must stop working once the lease is gone.
    await manager.host.invoke('release', { leaseId: 'lease.1' });
    const settled = calls.length;
    await expect(nested.list()).rejects.toMatchObject({
      code: 'CAPABILITY_UNAVAILABLE',
      capability: 'io.desktop.lease',
    });
    expect(calls.length).toBe(settled);
  });
});

describe('kernel desktop snapshots and element references', () => {
  it('stamps observations and fences element references to the observing lease', async () => {
    const manager = fakeManager();
    const calls: string[] = [];
    const barriers: unknown[] = [];
    const app = {
      name: 'Editor',
      getAXState: () => {
        calls.push('ax');
        return Promise.resolve('tree');
      },
      setValue: (element: number) => {
        calls.push(`set:${element}`);
        return Promise.resolve();
      },
      click: () => {
        calls.push('click');
        return Promise.resolve();
      },
    };
    const guarded = gateCua(
      {
        getApp: async () => app,
        getState: () => Promise.resolve('state'),
        rewriteDocumentation: () => 'docs',
      },
      manager.host,
      manager.host.invoke,
      {
        barrier: (pending: unknown) => barriers.push(pending),
        observedAt: () => '2026-01-02T03:04:05.006Z',
      },
    );
    await manager.host.invoke('acquire', { requestId: 'req-1' });
    expect(await guarded.getState()).toBe(
      '[desktop epoch desktop.1 observed 2026-01-02T03:04:05.006Z]\nstate',
    );
    const handle = await guarded.getApp('Editor');
    // Opening the app observed it under this lease.
    await handle.setValue(3, 'x');

    manager.control.holder = { leaseId: 'lease.2', epoch: 'desktop.2' };
    await manager.host.invoke('status', {});
    await expect(handle.setValue(3, 'x')).rejects.toMatchObject({
      code: 'ARGUMENT_INVALID',
      dimension: 'element',
    });
    await expect(handle.click({ element: 3 })).rejects.toMatchObject({
      code: 'ARGUMENT_INVALID',
    });
    // A point is not an element reference and needs no reobservation.
    await handle.click({ x: 1, y: 1 });
    expect(await handle.getAXState()).toBe(
      '[desktop epoch desktop.2 observed 2026-01-02T03:04:05.006Z]\ntree',
    );
    await handle.setValue(3, 'x');
    expect(calls).toEqual(['set:3', 'click', 'ax', 'set:3']);
    // Every admitted native call was offered to the kernel as a barrier.
    expect(barriers).toHaveLength(6);
    for (const pending of barriers) expect(pending).toBeInstanceOf(Promise);
  });

  it('returns observations unchanged without a kernel clock', async () => {
    const manager = fakeManager();
    const guarded = gateCua(
      {
        getState: () => Promise.resolve('state'),
        rewriteDocumentation: () => '',
      },
      manager.host,
      manager.host.invoke,
    );
    await manager.host.invoke('acquire', { requestId: 'req-1' });
    expect(await guarded.getState()).toBe('state');
  });
});

describe('kernel desktop observation generation', () => {
  it('sends the observation generation with each element reference', async () => {
    const payloads: Array<Record<string, unknown>> = [];
    let generation = 4;
    // eslint-disable-next-line prefer-const
    let host: ReturnType<typeof createDesktopHost>;
    const send = (frame: Sent) =>
      queueMicrotask(() => {
        const payload = JSON.parse(String(frame.payload)) as Record<
          string,
          unknown
        >;
        let value: unknown = null;
        if (frame.method === 'acquire')
          value = { leaseId: 'lease.1', epoch: 'desktop.1' };
        else if (frame.method === 'admitAction') {
          payloads.push(payload);
          value = { leaseId: 'lease.1', observation: generation };
        }
        host.handleResult({
          callId: frame.callId,
          result: { ok: true, value },
        });
      });
    host = createDesktopHost(send);
    const app = {
      getAXState: () => Promise.resolve('tree'),
      setValue: () => Promise.resolve(),
      typeText: () => Promise.resolve(),
    };
    const guarded = gateCua(
      { getApp: async () => app, rewriteDocumentation: () => '' },
      host,
      host.invoke,
    );
    await host.invoke('acquire', { requestId: 'req-1' });
    const handle = await guarded.getApp('Editor');
    await handle.setValue(1, 'x');
    generation = 5;
    await handle.getAXState();
    await handle.setValue(1, 'y');
    await handle.typeText('plain');
    expect(payloads.map((payload) => payload['observation'])).toEqual([
      undefined,
      4,
      undefined,
      5,
      undefined,
    ]);
    host.dispose();
  });
});

describe('kernel desktop bridge waits', () => {
  function recorder() {
    const frames: Sent[] = [];
    const host = createDesktopHost((frame: Sent) => frames.push(frame), 50);
    const reply = (callId: string, value: unknown) =>
      host.handleResult({ callId, result: { ok: true, value } });
    return { frames, host, reply };
  }

  it('keeps waiting for an acquire until its deadline plus a margin', async () => {
    vi.useFakeTimers();
    try {
      const { frames, host, reply } = recorder();
      const waiting = host.invoke('acquire', {
        requestId: 'r',
        deadlineMs: 60_000,
      });
      let settled = false;
      void waiting.then(
        () => (settled = true),
        () => (settled = true),
      );
      await vi.advanceTimersByTimeAsync(60_000);
      expect(settled).toBe(false);
      reply(frames[0]!.callId, { leaseId: 'lease.1', epoch: 'desktop.1' });
      await expect(waiting).resolves.toMatchObject({ leaseId: 'lease.1' });
      expect(host.activeLeaseId()).toBe('lease.1');
      // A call that does not wait on the manager keeps the short bound.
      const status = host.invoke('status', {});
      await vi.advanceTimersByTimeAsync(51);
      await expect(status).rejects.toMatchObject({ code: 'DEADLINE_EXPIRED' });
    } finally {
      vi.useRealTimers();
    }
  });

  it('abandons an acquire whose cell gave up and gives a late grant back', async () => {
    const { frames, host, reply } = recorder();
    const controller = new AbortController();
    const waiting = host.invoke(
      'acquire',
      { requestId: 'r', deadlineMs: 60_000 },
      { signal: controller.signal },
    );
    controller.abort();
    await expect(waiting).rejects.toMatchObject({ code: 'DEADLINE_EXPIRED' });
    const acquireId = frames[0]!.callId;
    expect(frames[1]).toMatchObject({ method: 'abandon' });
    expect(JSON.parse(String(frames[1]!.payload))).toEqual({
      callId: acquireId,
    });
    // The grant was already on its way: it is released, never adopted.
    reply(acquireId, { leaseId: 'lease.late', epoch: 'desktop.2' });
    expect(host.activeLeaseId()).toBeNull();
    expect(frames[2]).toMatchObject({ method: 'release' });
    expect(JSON.parse(String(frames[2]!.payload))).toEqual({
      leaseId: 'lease.late',
    });
    // A refused late answer releases nothing.
    const again = new AbortController();
    const second = host.invoke(
      'acquire',
      { requestId: 'r2' },
      { signal: again.signal },
    );
    again.abort();
    await expect(second).rejects.toMatchObject({ code: 'DEADLINE_EXPIRED' });
    const count = frames.length;
    host.handleResult({
      callId: frames[count - 2]!.callId,
      result: { ok: false, error: { code: 'DEADLINE_EXPIRED', message: 'x' } },
    });
    expect(frames).toHaveLength(count);
    host.dispose();
  });
});
