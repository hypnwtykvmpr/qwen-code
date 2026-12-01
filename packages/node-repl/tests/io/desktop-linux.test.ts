/**
 * @license
 * Copyright 2026 Qwen Team
 * SPDX-License-Identifier: Apache-2.0
 */

/**
 * ACCEPTANCE CUA-06.linux-x11 and CUA-06.linux-wayland: Linux display
 * attribution in the desktop capability report.
 *
 * The probe is unit-tested on every platform with an injected environment; on a
 * Linux host the live report is asserted to carry X11, XWayland and native
 * Wayland separately, to claim no native Wayland support, and to keep headless
 * managed I/O working.
 */

import { afterEach, describe, expect, it } from 'vitest';

import { probeLinuxDisplay } from '../../src/io/linux-display.js';
import { startCapBroker, type CapBroker } from './fixtures/cap/harness.js';
import type { CapabilityState } from '../../src/io/types.js';

const linux = process.platform === 'linux';
const brokers: CapBroker[] = [];

afterEach(async () => {
  for (const started of brokers.splice(0)) await started.close();
});

describe('CUA Linux display attribution', () => {
  it('reports X11, XWayland and native Wayland separately from the environment', () => {
    const x11Only = probeLinuxDisplay({
      platform: 'linux',
      env: { DISPLAY: ':0' },
      fileExists: () => true,
    });
    expect(x11Only).toMatchObject({
      applicable: true,
      x11: 'available',
      xwayland: 'absent',
      wayland: 'unavailable',
    });
    expect(x11Only.x11Detail).toContain('X11: available');
    expect(x11Only.xwaylandDetail).toContain('XWayland: absent');
    expect(x11Only.waylandDetail).toContain('Native Wayland');

    const xwayland = probeLinuxDisplay({
      platform: 'linux',
      env: { DISPLAY: ':1', WAYLAND_DISPLAY: 'wayland-0' },
      fileExists: () => false,
    });
    expect(xwayland).toMatchObject({
      x11: 'available',
      xwayland: 'present',
      wayland: 'available',
    });
    expect(xwayland.xwaylandDetail).toContain('configuration derivation');
    expect(xwayland.x11Detail).toContain('XAUTHORITY is unset');

    const waylandOnly = probeLinuxDisplay({
      platform: 'linux',
      env: { WAYLAND_DISPLAY: 'wayland-0' },
    });
    expect(waylandOnly).toMatchObject({
      x11: 'unavailable',
      xwayland: 'unknown',
      wayland: 'available',
    });
    expect(waylandOnly.x11Detail).toContain('X11: unavailable');

    // A malformed DISPLAY is not treated as X11.
    for (const display of ['', 'localhost', 'unix:', ':'])
      expect(
        probeLinuxDisplay({ platform: 'linux', env: { DISPLAY: display } }).x11,
      ).toBe('unavailable');

    // No path or secret value is printed, only set/unset and file presence.
    const authority = probeLinuxDisplay({
      platform: 'linux',
      env: { DISPLAY: ':0', XAUTHORITY: '/run/user/1000/xauth/secret-name' },
      fileExists: () => true,
    });
    expect(authority.x11Detail).toContain('XAUTHORITY names an existing file');
    expect(authority.x11Detail).not.toContain('secret-name');

    const elsewhere = probeLinuxDisplay({ platform: 'darwin', env: {} });
    expect(elsewhere.applicable).toBe(false);
    expect(elsewhere.x11).toBe('unavailable');
  });
});

if (linux) {
  describe('CUA-06.linux-x11 X11 and XWayland are reported separately', () => {
    it('attributes X11, XWayland and native Wayland without claiming Wayland support', async () => {
      const started = await startCapBroker();
      brokers.push(started);
      const state = await started.ok<{
        capabilities: { features: Record<string, CapabilityState> };
      }>('io_capabilities');
      const features = state.capabilities.features;
      const probe = probeLinuxDisplay();
      for (const name of [
        'io.desktop.accessibility',
        'io.desktop.apps',
        'io.desktop.screenshot',
        'io.desktop.input',
      ]) {
        const detail = String(features[name]?.detail ?? '');
        expect(detail).toContain(
          probe.x11 === 'available' ? 'X11: available' : 'X11: unavailable',
        );
        expect(detail).toContain(
          probe.xwayland === 'present'
            ? 'XWayland: present'
            : probe.xwayland === 'absent'
              ? 'XWayland: absent'
              : 'XWayland: unknown',
        );
        expect(detail).toContain('Native Wayland:');
        // Attribution is not a support claim.
        expect(features[name]?.supported).toBe(false);
      }

      // Headless managed I/O still passes on the same host.
      const session = await started.session();
      const run = await started.ok<{ operation: { operationId: string } }>(
        'io_run',
        {
          session,
          requestId: started.requestId(),
          spec: {
            kind: 'shell',
            engine: 'sh',
            script: 'echo headless-ok',
            mode: 'script',
          },
          waitMs: 1_000,
        },
      );
      const waited = await started.ok<{ status: { terminal: unknown } }>(
        'io_wait',
        { session, operation: run.operation.operationId, maxWaitMs: 5_000 },
      );
      expect(waited.status.terminal).not.toBe(null);
    }, 60_000);
  });

  describe('CUA-06.linux-wayland native Wayland is unsupported and separate', () => {
    it('never serves a native Wayland desktop operation through X11', async () => {
      const started = await startCapBroker();
      brokers.push(started);
      const state = await started.ok<{
        capabilities: { features: Record<string, CapabilityState> };
      }>('io_capabilities');
      const features = state.capabilities.features;
      // Native Wayland has no separate capability of its own; it is reported
      // inside the display attribution and never as support.
      for (const name of [
        'io.desktop.accessibility',
        'io.desktop.apps',
        'io.desktop.screenshot',
        'io.desktop.input',
      ]) {
        expect(features[name]?.supported).toBe(false);
        expect(String(features[name]?.detail ?? '')).toMatch(
          /native Wayland desktop operation (is|remains) unsupported/,
        );
      }
    }, 60_000);
  });
}
