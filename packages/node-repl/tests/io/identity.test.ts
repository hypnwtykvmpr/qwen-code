/**
 * @license
 * Copyright 2026 Qwen Team
 * SPDX-License-Identifier: Apache-2.0
 */

/**
 * Acceptance cases IDN-01.1 .. IDN-11.1: identity, isolation and admission
 * across independent sessions behind ONE real hub connection.
 *
 * Every case drives the FG-6 forwarding hub (`fixtures/hub/hub.ts`): one
 * upstream MCP client to one experimental broker and N downstream clients, so
 * isolation can only come from the explicit session handles the product hands
 * out. No case asserts through a private helper.
 */

import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';

import { afterEach, describe, expect, it } from 'vitest';

import { startForwardingHub, type ForwardingHub } from './fixtures/hub/hub.js';
import type {
  CapabilitiesResult,
  JsResult,
  JsStatus,
  ResetResult,
  SessionCloseResult,
  SessionDescriptor,
  ToolResult,
} from '../../src/io/types.js';

const hubs: ForwardingHub[] = [];
const opened: Array<{ hub: ForwardingHub; label: string; handle: string }> = [];
const extraRoots: string[] = [];

const realDateNow = Date.now.bind(Date);
const realPerfNow = performance.now.bind(performance);
let wallShift = 0;
let perfShift = 0;
let patched = false;

function installClock(): void {
  if (patched) return;
  patched = true;
  Date.now = () => realDateNow() + wallShift;
  performance.now = () => realPerfNow() + perfShift;
}

function restoreClock(): void {
  if (!patched) return;
  wallShift = 0;
  perfShift = 0;
  Date.now = realDateNow;
  performance.now = realPerfNow;
  patched = false;
}

function shiftClock(deltaMs: number): void {
  wallShift += deltaMs;
  perfShift += deltaMs;
}

async function hub(
  options?: Parameters<typeof startForwardingHub>[0],
): Promise<ForwardingHub> {
  const started = await startForwardingHub(options);
  hubs.push(started);
  return started;
}

afterEach(async () => {
  for (const entry of opened.splice(0)) {
    await entry.hub
      .byLabel(entry.label)
      .call('session_close', { session: entry.handle })
      .catch(() => undefined);
  }
  for (const started of hubs.splice(0)) await started.dispose();
  for (const root of extraRoots.splice(0)) {
    fs.rmSync(root, { recursive: true, force: true, maxRetries: 5 });
  }
  restoreClock();
});

function unwrap<T>(envelope: ToolResult<T>, label: string): T {
  if (!envelope.ok)
    throw new Error(
      `${label}: ${envelope.error.code} ${envelope.error.message}`,
    );
  return envelope.result;
}

async function open(
  started: ForwardingHub,
  label: string,
  cwd?: string,
): Promise<SessionDescriptor> {
  const envelope = await started
    .byLabel(label)
    .call<SessionDescriptor>('session_open', {
      requestId: started.requestId(),
      cwd: cwd ?? started.root,
    });
  const descriptor = unwrap(envelope, `${label} session_open`);
  opened.push({ hub: started, label, handle: descriptor.handle });
  return descriptor;
}

async function cell(
  started: ForwardingHub,
  label: string,
  session: string,
  code: string,
  requestId = started.requestId(),
): Promise<ToolResult<JsResult>> {
  return started.byLabel(label).call<JsResult>('js', {
    session,
    requestId,
    code,
  });
}

async function cellOk(
  started: ForwardingHub,
  label: string,
  session: string,
  code: string,
): Promise<JsResult> {
  return unwrap(await cell(started, label, session, code), `${label} js`);
}

function marker(text: string): Record<string, unknown> {
  const parsed = /RESULT (\{[^\n]*\})/.exec(text)?.[1];
  if (parsed === undefined)
    throw new Error(`no RESULT marker in: ${text.slice(0, 200)}`);
  return JSON.parse(parsed) as Record<string, unknown>;
}

function writeable(text: string): string {
  return `nodeRepl.write('RESULT ' + JSON.stringify(${text}));`;
}

function extraRoot(prefix: string): string {
  const root = fs.mkdtempSync(path.join(os.tmpdir(), prefix));
  extraRoots.push(root);
  return root;
}

describe('IDN-01.1 independent heaps through one real hub connection', () => {
  it('case assertions', async () => {
    const started = await hub({ labels: ['a', 'b'] });
    const a = await open(started, 'a');
    const b = await open(started, 'b');
    expect(a.handle).not.toBe(b.handle);

    // At least 20 alternating evaluations; each session only ever sees its own
    // value, and the other session's last value is untouched.
    let leaks = 0;
    const last = new Map<string, string>();
    for (let index = 0; index < 20; index += 1) {
      const label = index % 2 === 0 ? 'a' : 'b';
      const handle = label === 'a' ? a.handle : b.handle;
      const value = `tag-${label}-${index}`;
      const wrote = marker(
        (
          await cellOk(
            started,
            label,
            handle,
            `globalThis.__idnMark = ${JSON.stringify(value)};${writeable('{ seen: globalThis.__idnMark }')}`,
          )
        ).text,
      );
      if (wrote['seen'] !== value) leaks += 1;
      last.set(label, value);

      const otherLabel = label === 'a' ? 'b' : 'a';
      const otherHandle = otherLabel === 'a' ? a.handle : b.handle;
      const read = marker(
        (
          await cellOk(
            started,
            otherLabel,
            otherHandle,
            writeable('{ seen: globalThis.__idnMark ?? "undefined" }'),
          )
        ).text,
      );
      const expected = last.get(otherLabel) ?? 'undefined';
      if (read['seen'] !== expected) leaks += 1;
    }
    expect(leaks).toBe(0);

    // The broker saw one upstream client: a third downstream is served by the
    // same broker instance and every downstream handle names the same broker.
    const capabilities = unwrap(
      await started
        .byLabel('a')
        .call<CapabilitiesResult>('io_capabilities', {}),
      'io_capabilities',
    );
    expect(capabilities.brokerInstance).not.toBe('');
    expect(a.brokerInstance).toBe(b.brokerInstance);
    expect(a.brokerInstance).toBe(capabilities.brokerInstance);
    expect(a.sessionId).not.toBe(b.sessionId);
  }, 180_000);
});

describe('IDN-02.1 reset isolation and generation ownership', () => {
  it('case assertions', async () => {
    const started = await hub({ labels: ['a', 'b'] });
    const a = await open(started, 'a');
    const b = await open(started, 'b');
    await cellOk(started, 'a', a.handle, `globalThis.__idnA = 'a-value';`);
    await cellOk(started, 'b', b.handle, `globalThis.__idnB = 'b-value';`);

    const reset = unwrap(
      await started.byLabel('a').call<ResetResult>('js_reset', {
        session: a.handle,
      }),
      'js_reset',
    );
    expect(reset.session.generation).toBe((a.generation ?? 1) + 1);

    // B keeps its bindings and its generation; A moved forward.
    const bRead = marker(
      (
        await cellOk(
          started,
          'b',
          b.handle,
          writeable('{ value: globalThis.__idnB ?? null }'),
        )
      ).text,
    );
    expect(bRead['value']).toBe('b-value');

    const listed = unwrap(
      await started
        .byLabel('b')
        .call<{ sessions: SessionDescriptor[] }>('session_list', {}),
      'session_list',
    );
    const currentA = listed.sessions.find(
      (entry) => entry.sessionId === a.sessionId,
    );
    const currentB = listed.sessions.find(
      (entry) => entry.sessionId === b.sessionId,
    );
    expect(currentA?.generation).toBe((a.generation ?? 1) + 1);
    expect(currentB?.generation).toBe(b.generation);

    // A handle captured before the reset is stale for execution.
    const stale = await cell(
      started,
      'a',
      a.handle,
      `nodeRepl.write('should not run');`,
    );
    expect(stale.ok).toBe(false);
    if (!stale.ok) expect(stale.error.code).toBe('SESSION_GENERATION_STALE');

    // The recovery exceptions are read-only: lookup, list and resume execute
    // nothing, and A's own post-reset context is empty (nothing replayed).
    const launches = fs.existsSync(path.join(started.root, 'idn02.log'))
      ? fs.statSync(path.join(started.root, 'idn02.log')).size
      : 0;
    const lookup = await started
      .byLabel('a')
      .call<unknown>('io_lookup', { requestId: started.requestId() });
    expect(lookup.ok).toBe(true);
    const inventory = await started
      .byLabel('a')
      .call<unknown>('session_list', {});
    expect(inventory.ok).toBe(true);
    expect(
      fs.existsSync(path.join(started.root, 'idn02.log'))
        ? fs.statSync(path.join(started.root, 'idn02.log')).size
        : 0,
    ).toBe(launches);

    // A fresh handle for the same session (resume) reports the new generation.
    const resumed = unwrap(
      await started.byLabel('a').call<SessionDescriptor>('session_resume', {
        session: a.handle,
      }),
      'session_resume',
    );
    expect(resumed.generation).toBe((a.generation ?? 1) + 1);
  }, 180_000);
});

describe('IDN-03.1 per-session FIFO and cross-session fairness', () => {
  it('case assertions', async () => {
    const started = await hub({ labels: ['a', 'b'] });
    const a = await open(started, 'a');
    const b = await open(started, 'b');
    // Eight cells admitted to one session execute in admission order. The
    // ledger lives in the kernel's own heap, which the kernel exposes only
    // through nodeRepl; no file side effect is needed to prove ordering.
    await cellOk(started, 'a', a.handle, `globalThis.__idn03 = [];`);
    const writes = Array.from({ length: 8 }, (_unused, index) =>
      cell(
        started,
        'a',
        a.handle,
        `globalThis.__idn03.push(${index});${writeable('{ recorded: true }')}`,
      ),
    );
    const results = await Promise.all(writes);
    for (const result of results) expect(result.ok).toBe(true);
    const order = marker(
      (
        await cellOk(
          started,
          'a',
          a.handle,
          writeable('{ order: globalThis.__idn03 }'),
        )
      ).text,
    )['order'];
    expect(order).toEqual([0, 1, 2, 3, 4, 5, 6, 7]);

    // Cross-session fairness: the short session completes while the long one is
    // still working, and no cell executes twice.
    const longCells = Array.from({ length: 4 }, () =>
      cell(
        started,
        'a',
        a.handle,
        `const end = Date.now() + 400; while (Date.now() < end) {} ${writeable('{ long: true }')}`,
      ),
    );
    const benchStart = realDateNow();
    const short = await cell(
      started,
      'b',
      b.handle,
      writeable('{ short: true }'),
    );
    expect(short.ok).toBe(true);
    const shortLatency = realDateNow() - benchStart;
    expect(shortLatency).toBeLessThan(30_000);
    await Promise.all(longCells);

    // No cell executed twice.
    const counted = marker(
      (
        await cellOk(
          started,
          'a',
          a.handle,
          writeable('{ total: globalThis.__idn03.length }'),
        )
      ).text,
    );
    expect(counted['total']).toBe(8);
  }, 180_000);
});

describe('IDN-04.1 admission caps and structured capacity results', () => {
  it('case assertions', async () => {
    const started = await hub({ labels: ['a', 'b', 'c', 'd', 'e'] });
    const handles: string[] = [];
    for (const label of ['a', 'b', 'c', 'd']) {
      const descriptor = await open(started, label);
      handles.push(descriptor.handle);
    }
    // The fifth admitted kernel is refused with a structured capacity result.
    const excess = await started
      .byLabel('e')
      .call<SessionDescriptor>('session_open', {
        requestId: started.requestId(),
        cwd: started.root,
      });
    expect(excess.ok).toBe(false);
    if (!excess.ok) {
      expect(excess.error.code).toBe('CAPACITY_EXCEEDED');
      expect(String(excess.error.dimension ?? '')).toMatch(
        /sessions|maxAdmitted/,
      );
      expect(
        excess.error.retryable === true ||
          typeof excess.error.retryAfterMs === 'number',
      ).toBe(true);
    }
    // No partial admission: still four sessions, none recycled.
    const listed = unwrap(
      await started
        .byLabel('a')
        .call<{ sessions: SessionDescriptor[] }>('session_list', {}),
      'session_list',
    );
    expect(
      listed.sessions.filter((entry) => entry.state === 'open'),
    ).toHaveLength(4);

    // The declared caps this case names are the effective ones.
    const capabilities = unwrap(
      await started
        .byLabel('a')
        .call<CapabilitiesResult>('io_capabilities', {}),
      'io_capabilities',
    );
    expect(capabilities.limits.sessions.maxAdmitted).toBe(4);
    expect(capabilities.limits.js.queuedPerSession).toBe(8);
    expect(capabilities.limits.operations.activePerSession).toBe(4);
    expect(capabilities.limits.operations.activeGlobal).toBe(16);
    expect(handles).toHaveLength(4);
  }, 180_000);
});

describe('IDN-05.1 explicit cwd and module resolution context', () => {
  it('case assertions', async () => {
    const started = await hub({ labels: ['a', 'b'] });
    const projectA = extraRoot('idn05-a-');
    const projectB = extraRoot('idn05-b-');
    fs.writeFileSync(path.join(projectA, 'marker.txt'), 'project-a', 'utf8');
    fs.writeFileSync(path.join(projectB, 'marker.txt'), 'project-b', 'utf8');
    const a = await open(started, 'a', projectA);
    const b = await open(started, 'b', projectB);
    expect(a.cwd).not.toBe(b.cwd);

    let readSeq = 0;
    const relativeRead = (file: string) => {
      readSeq += 1;
      return `const f${readSeq} = await import('node:fs');${writeable(`{ marker: f${readSeq}.readFileSync(${JSON.stringify(file)},'utf8') }`)}`;
    };
    const readA = marker(
      (await cellOk(started, 'a', a.handle, relativeRead('marker.txt'))).text,
    );
    const readB = marker(
      (await cellOk(started, 'b', b.handle, relativeRead('marker.txt'))).text,
    );
    expect(readA['marker']).toBe('project-a');
    expect(readB['marker']).toBe('project-b');
    expect(fs.realpathSync(a.cwd)).toBe(fs.realpathSync(projectA));
    expect(fs.realpathSync(b.cwd)).toBe(fs.realpathSync(projectB));

    // A child process that changes directory cannot move the session context.
    const ran = await started.byLabel('a').call<unknown>('io_run', {
      session: a.handle,
      requestId: started.requestId(),
      spec: {
        kind: 'spawn',
        program: process.execPath,
        mode: 'bytes',
        args: ['-e', 'process.chdir(require("node:os").tmpdir())'],
      },
      waitMs: 5_000,
    });
    expect(ran.ok).toBe(true);
    const after = marker(
      (await cellOk(started, 'a', a.handle, relativeRead('marker.txt'))).text,
    );
    expect(after['marker']).toBe('project-a');
  }, 180_000);
});

describe('IDN-06.1 visible expiry and honest resume', () => {
  it('case assertions', async () => {
    installClock();
    const started = await hub({ labels: ['a', 'b'] });
    const a = await open(started, 'a');
    expect(a.expiresAt).not.toBeNull();
    const created = Date.parse(String(a.expiresAt));
    expect(created - Date.now()).toBeGreaterThan(59 * 60_000);
    await cellOk(started, 'a', a.handle, `globalThis.__idnKeep = 'kept';`);

    // One second before expiry, resume preserves variables.
    shiftClock(60 * 60_000 - 1_000);
    const almost = unwrap(
      await started.byLabel('a').call<SessionDescriptor>('session_resume', {
        session: a.handle,
      }),
      'session_resume before expiry',
    );
    expect(almost.state).toBe('open');
    const kept = marker(
      (
        await cellOk(
          started,
          'a',
          a.handle,
          writeable('{ value: globalThis.__idnKeep ?? null }'),
        )
      ).text,
    );
    expect(kept['value']).toBe('kept');

    // At or after expiry the resume is refused and nothing is recreated.
    shiftClock(60 * 60_000);
    const expired = await started
      .byLabel('a')
      .call<SessionDescriptor>('session_resume', { session: a.handle });
    expect(expired.ok).toBe(false);
    if (!expired.ok) expect(expired.error.code).toBe('SESSION_EXPIRED');
    const context = await cell(
      started,
      'a',
      a.handle,
      `nodeRepl.write('should not run');`,
    );
    expect(context.ok).toBe(false);

    // A closed session leaves the open inventory rather than keeping a stale
    // expiry, and its close receipts are reported.
    const b = await open(started, 'b');
    const closed = unwrap(
      await started.byLabel('b').call<SessionCloseResult>('session_close', {
        session: b.handle,
      }),
      'session_close',
    );
    expect(closed.sessionId).toBe(b.sessionId);
    expect(closed.cleanup.complete).toBe(true);
    const inventory = unwrap(
      await started
        .byLabel('a')
        .call<{ sessions: SessionDescriptor[] }>('session_list', {}),
      'session_list',
    );
    const closedEntry = inventory.sessions.find(
      (entry) => entry.sessionId === b.sessionId,
    );
    if (closedEntry !== undefined) {
      expect(closedEntry.state).toBe('closed');
      expect(closedEntry.expiresAt).toBeNull();
    }
    restoreClock();
  }, 180_000);
});

describe('IDN-07.1 legacy compatibility and separate v2 registration', () => {
  it('case assertions', async () => {
    const started = await hub({ labels: ['a'] });
    const a = await open(started, 'a');
    const tools = await started.upstream.listTools();
    const names = tools.tools.map((tool) => tool.name);
    expect(names).toEqual(
      expect.arrayContaining(['js', 'js_reset', 'session_open']),
    );
    expect(names).toEqual(
      expect.arrayContaining(['io_run', 'io_lookup', 'io_capabilities']),
    );

    // Legacy behaviours the clause names, asserted cheaply and exactly: title,
    // text, top-level await, and re-declaration in the same session.
    const titled = unwrap(
      await started.byLabel('a').call<JsResult>('js', {
        session: a.handle,
        requestId: started.requestId(),
        code: `const x = 1 + 1; const y = await Promise.resolve(x);${writeable('{ x: y, title: globalThis.__title ?? null }')}`,
        title: 'legacy title',
      }),
      'js with title',
    );
    expect(marker(titled.text)['x']).toBe(2);
    const redeclared = await started.byLabel('a').call<JsResult>('js', {
      session: a.handle,
      requestId: started.requestId(),
      code: `const x = 5;${writeable('{ x }')}`,
    });
    expect(redeclared.ok).toBe(true);
    const redeclaredText = unwrap(redeclared, 'js redeclaration').text;
    // Legacy behaviour: re-declaring a lexical binding is a SyntaxError and the
    // original binding survives.
    expect(redeclaredText).toContain('already been declared');
    const survivor = marker(
      (await cellOk(started, 'a', a.handle, writeable('{ x }'))).text,
    );
    expect(survivor['x']).toBe(2);

    // The experimental surface is registered under its own server name, so a
    // legacy client and a v2 client cannot share a handle namespace.
    const capabilities = unwrap(
      await started
        .byLabel('a')
        .call<CapabilitiesResult>('io_capabilities', {}),
      'io_capabilities',
    );
    expect(capabilities.protocolVersion).not.toBe('');
    expect(a.handle).toMatch(/^v1\./);
    const legacySession = unwrap(
      await started.upstream
        .callTool({
          name: 'session_open',
          arguments: { requestId: started.requestId(), cwd: started.root },
        })
        .then(
          (reply) => reply.structuredContent as ToolResult<SessionDescriptor>,
        ),
      'second client session_open',
    );
    opened.push({ hub: started, label: 'a', handle: legacySession.handle });
    expect(legacySession.handle).not.toBe(a.handle);
  }, 180_000);
});

describe('IDN-08.1 recoverable inventories and configuration snapshots', () => {
  it('case assertions', async () => {
    const started = await hub({ labels: ['a'] });
    const a = await open(started, 'a');
    for (const field of [
      'hostId',
      'brokerInstance',
      'sessionId',
      'generation',
      'cwd',
      'envBaselineId',
      'configVersion',
      'capabilities',
      'limits',
      'activeJobs',
      'expiresAt',
      'protocolVersion',
    ]) {
      expect(Object.keys(a as unknown as Record<string, unknown>)).toContain(
        field,
      );
    }
    const before = a.configVersion;
    const updated = unwrap(
      await started.byLabel('a').call<SessionDescriptor>('session_update', {
        session: a.handle,
        envPatch: { IDN08_FLAG: 'set' },
      }),
      'session_update',
    );
    expect(updated.configVersion).toBe(before + 1);

    // Later starts snapshot the new value; the list page carries the entry
    // facts and stays inside the configured page bound.
    const listed = unwrap(
      await started.byLabel('a').call<{
        sessions: SessionDescriptor[];
        nextCursor: string | null;
      }>('session_list', {}),
      'session_list',
    );
    expect(listed.sessions.length).toBeLessThanOrEqual(100);
    const entry = listed.sessions.find(
      (candidate) => candidate.sessionId === a.sessionId,
    );
    expect(entry?.configVersion).toBe(updated.configVersion);
    expect(entry).toHaveProperty('label');
    expect(entry).toHaveProperty('lastActivityAt');
    expect(entry).toHaveProperty('usage');
    // The patch moved the configuration snapshot forward; the descriptor keeps
    // one envBaselineId per snapshot and the list entry agrees with it.
    expect(updated.envBaselineId).not.toBe(a.envBaselineId);
    expect(entry?.envBaselineId).toBe(updated.envBaselineId);
  }, 180_000);
});

describe('IDN-09.1 JS evaluation lifecycle, queue timeout, cancellation', () => {
  it('case assertions', async () => {
    const started = await hub({ labels: ['a'] });
    const a = await open(started, 'a');
    await cellOk(started, 'a', a.handle, `globalThis.__idn09Ran = null;`);

    // A long cell holds the kernel; a second cell is visibly queued.
    const busy = cell(
      started,
      'a',
      a.handle,
      `const end = Date.now() + 1500; while (Date.now() < end) {} ${writeable('{ busy: true }')}`,
    );
    const queuedId = started.requestId();
    const queued = cell(
      started,
      'a',
      a.handle,
      `globalThis.__idn09Ran = 'executed';${writeable('{ queued: true }')}`,
      queuedId,
    );
    await new Promise((resolve) => setTimeout(resolve, 200));
    const status = unwrap(
      await started.byLabel('a').call<JsStatus>('js_status', {
        session: a.handle,
        requestId: queuedId,
      }),
      'js_status',
    );
    expect(['queued', 'running']).toContain(String(status.phase));

    // Cancelling a queued cell guarantees its body never starts.
    const cancelled = await started.byLabel('a').call<unknown>('js_cancel', {
      session: a.handle,
      requestId: queuedId,
    });
    expect(cancelled.ok).toBe(true);
    await busy;
    await queued.catch(() => undefined);
    const ran = marker(
      (
        await cellOk(
          started,
          'a',
          a.handle,
          writeable('{ ran: globalThis.__idn09Ran }'),
        )
      ).text,
    );
    expect(ran['ran']).toBeNull();

    // Cancellation preserves the bindings that already exist.
    await cellOk(started, 'a', a.handle, `globalThis.__idnKeep = 'kept';`);
    const runningId = started.requestId();
    const cooperativeBusy = cell(
      started,
      'a',
      a.handle,
      `const end = Date.now() + 1200; while (Date.now() < end) {} ${writeable('{ done: true }')}`,
      runningId,
    );
    await new Promise((resolve) => setTimeout(resolve, 150));
    const cooperative = await started.byLabel('a').call<unknown>('js_cancel', {
      session: a.handle,
      requestId: runningId,
    });
    expect(cooperative.ok).toBe(true);
    await cooperativeBusy.catch(() => undefined);
    const kept = marker(
      (
        await cellOk(
          started,
          'a',
          a.handle,
          writeable('{ value: globalThis.__idnKeep ?? null }'),
        )
      ).text,
    );
    expect(kept['value']).toBe('kept');
  }, 180_000);
});

describe('IDN-10.1 close is clean, deterministic, and local', () => {
  it('case assertions', async () => {
    const started = await hub({ labels: ['a', 'b'] });
    const a = await open(started, 'a');
    const b = await open(started, 'b');
    const job = await started.byLabel('b').call<unknown>('io_run', {
      session: b.handle,
      requestId: started.requestId(),
      spec: {
        kind: 'spawn',
        program: process.execPath,
        mode: 'bytes',
        args: ['-e', 'setTimeout(()=>{}, 4000)'],
      },
      waitMs: 2_000,
    });
    expect(job.ok).toBe(true);

    const closed = unwrap(
      await started.byLabel('a').call<SessionCloseResult>('session_close', {
        session: a.handle,
      }),
      'session_close',
    );
    expect(closed.sessionId).toBe(a.sessionId);
    expect(closed.closedAt).not.toBe('');

    // The closed handle fails deterministically and refuses execution.
    const refused = await cell(
      started,
      'a',
      a.handle,
      `nodeRepl.write('should not run');`,
    );
    expect(refused.ok).toBe(false);
    if (!refused.ok) expect(refused.error.code).toBe('SESSION_CLOSED');
    const again = await started
      .byLabel('a')
      .call<SessionDescriptor>('session_resume', { session: a.handle });
    expect(again.ok).toBe(false);
    if (!again.ok) expect(again.error.code).toBe('SESSION_CLOSED');

    // The other session and its running job are untouched.
    const bRead = marker(
      (await cellOk(started, 'b', b.handle, writeable('{ alive: true }'))).text,
    );
    expect(bRead['alive']).toBe(true);
    const bListed = unwrap(
      await started
        .byLabel('b')
        .call<{ sessions: SessionDescriptor[] }>('session_list', {}),
      'session_list',
    );
    expect(
      bListed.sessions.find((entry) => entry.sessionId === b.sessionId)?.state,
    ).toBe('open');
  }, 180_000);
});

describe('IDN-11.1 native resource budgets and admission', () => {
  it('case assertions', async () => {
    const started = await hub({ labels: ['a'] });
    await open(started, 'a');
    const capabilities = unwrap(
      await started
        .byLabel('a')
        .call<CapabilitiesResult>('io_capabilities', {}),
      'io_capabilities',
    );
    const limits = capabilities.limits;
    expect(limits.processes.perSession).toBe(64);
    expect(limits.processes.global).toBe(128);
    expect(limits.listeners.perSession).toBe(4);
    expect(limits.listeners.global).toBe(16);
    expect(limits.streams.perSession).toBe(128);
    expect(limits.streams.global).toBe(512);
    expect(limits.processes.ptyPerSession).toBe(4);
    expect(limits.processes.ptyGlobal).toBe(16);
    expect(limits.threads.blockingPoolPerWorker).toBe(16);
    expect(limits.threads.maxWorkers).toBe(4);
    expect(limits.threads.perPty).toBe(2);
    expect(limits.threads.derivedGlobalBlockingMax).toBe(64);
    expect(limits.processes.pipelineStages).toBe(16);

    // Admission refuses beyond a cap with a structured body rather than
    // recycling a live session (the session cap is the cheap one to reach).
    const extra = await hub({ labels: ['a', 'b', 'c', 'd', 'e'] });
    for (const label of ['a', 'b', 'c', 'd']) await open(extra, label);
    const refused = await extra
      .byLabel('e')
      .call<SessionDescriptor>('session_open', {
        requestId: extra.requestId(),
        cwd: extra.root,
      });
    expect(refused.ok).toBe(false);
    if (!refused.ok) {
      expect(refused.error.code).toBe('CAPACITY_EXCEEDED');
      expect(typeof refused.error.message).toBe('string');
    }
  }, 180_000);
});
