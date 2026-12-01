/**
 * @license
 * Copyright 2026 Qwen Team
 * SPDX-License-Identifier: Apache-2.0
 */

/**
 * ACCEPTANCE CUA-06.macos: macOS host permission attribution.
 *
 * Accessibility and Screen Recording are separate TCC grants. The capability
 * report reads both with prompt-free predicates and reports each grant state
 * separately; a grant is never a support claim, and nothing here opens System
 * Settings or requests a permission. The permission probe itself is unit-tested
 * on every platform with an injected runner.
 */

import { afterEach, describe, expect, it } from 'vitest';

import { probeMacosPermissions } from '../../src/io/macos-permissions.js';
import {
  capabilities,
  startCapBroker,
  type CapBroker,
} from './fixtures/cap/harness.js';

const darwin = process.platform === 'darwin';
const brokers: CapBroker[] = [];

afterEach(async () => {
  for (const started of brokers.splice(0)) await started.close();
});

describe('CUA platform permission attribution', () => {
  it('reports each macOS permission separately and never as a grant it did not observe', () => {
    const granted = probeMacosPermissions({
      platform: 'darwin',
      run: () =>
        JSON.stringify({ accessibility: true, screenRecording: false }),
    });
    expect(granted).toMatchObject({
      applicable: true,
      accessibility: 'granted',
      screenRecording: 'denied',
    });
    expect(granted.accessibilityDetail).toContain(
      'Accessibility permission: granted',
    );
    expect(granted.screenRecordingDetail).toContain(
      'Screen Recording permission: not granted',
    );

    const failed = probeMacosPermissions({
      platform: 'darwin',
      run: () => {
        throw new Error('osascript unavailable');
      },
    });
    expect(failed.accessibility).toBe('unknown');
    expect(failed.screenRecording).toBe('unknown');
    expect(failed.accessibilityDetail).toContain('unknown');
    expect(failed.screenRecordingDetail).toContain('unknown');

    const elsewhere = probeMacosPermissions({ platform: 'linux' });
    expect(elsewhere).toMatchObject({
      applicable: false,
      accessibility: 'unknown',
      screenRecording: 'unknown',
    });
  });
});

if (darwin) {
  describe('CUA-06.macos macOS host permission attribution', () => {
    it('attributes Accessibility and Screen Recording individually in the report', async () => {
      const started = await startCapBroker();
      brokers.push(started);
      const state = await capabilities(started);
      const features = state.capabilities.features as Record<
        string,
        { supported: boolean; detail?: string }
      >;

      // Each desktop function is reported separately.
      for (const name of [
        'io.desktop.browser',
        'io.desktop.apps',
        'io.desktop.accessibility',
        'io.desktop.screenshot',
        'io.desktop.input',
      ]) {
        expect(features[name]).toBeDefined();
        expect(features[name]?.supported).toBe(false);
      }
      const accessibility = String(
        features['io.desktop.accessibility']?.detail ?? '',
      );
      const screenshot = String(
        features['io.desktop.screenshot']?.detail ?? '',
      );
      expect(accessibility).toMatch(
        /Accessibility permission: (granted|not granted|unknown)/,
      );
      expect(screenshot).toMatch(
        /Screen Recording permission: (granted|not granted|unknown)/,
      );
      // The two attributions are independent and a grant is not support.
      expect(accessibility).not.toContain('Screen Recording permission');
      expect(screenshot).not.toContain('Accessibility permission');
      expect(features['io.desktop.accessibility']?.supported).toBe(false);
      expect(features['io.desktop.screenshot']?.supported).toBe(false);
    }, 60_000);
  });
}
