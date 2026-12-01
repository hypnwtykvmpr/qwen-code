/**
 * @license
 * Copyright 2026 Qwen Team
 * SPDX-License-Identifier: Apache-2.0
 */

/**
 * macOS host-permission attribution (CUA-06).
 *
 * Accessibility and Screen Recording are separate TCC grants. Both are read
 * here with prompt-free system predicates:
 *   - `AXIsProcessTrusted()` reports the Accessibility grant without prompting.
 *   - `CGPreflightScreenCaptureAccess()` reports the Screen Recording grant
 *     without prompting (unlike `CGRequestScreenCaptureAccess`).
 *
 * The predicates are reached through the JavaScript for Automation ObjC bridge,
 * which is a supported system interface and needs no native addon export. A
 * failed or unavailable probe reports `unknown` for each permission separately;
 * it is never presented as a grant. Nothing here opens System Settings, requests
 * a permission, or changes a TCC record.
 */

import { execFileSync } from 'node:child_process';

export type MacosPermissionState = 'granted' | 'denied' | 'unknown';

export interface MacosPermissionReport {
  /** False on any platform other than darwin. */
  readonly applicable: boolean;
  readonly accessibility: MacosPermissionState;
  readonly screenRecording: MacosPermissionState;
  /** One bounded sentence per permission plus the reason for any unknown. */
  readonly accessibilityDetail: string;
  readonly screenRecordingDetail: string;
}

const PROBE_SCRIPT = [
  'ObjC.import("ApplicationServices");',
  'ObjC.import("CoreGraphics");',
  'const ax = $.AXIsProcessTrusted();',
  'const scr = $.CGPreflightScreenCaptureAccess();',
  'JSON.stringify({ accessibility: Boolean(ax), screenRecording: Boolean(scr) });',
].join('\n');

export interface MacosPermissionProbeOptions {
  readonly platform?: NodeJS.Platform;
  /** Test seam: runs the prompt-free probe and returns its JSON text. */
  readonly run?: (script: string) => string;
}

function defaultRun(script: string): string {
  return execFileSync('osascript', ['-l', 'JavaScript', '-e', script], {
    encoding: 'utf8',
    timeout: 2_500,
    stdio: ['ignore', 'pipe', 'ignore'],
  }).trim();
}

function stateLine(
  name: string,
  state: MacosPermissionState,
  reason: string | null,
): string {
  if (state === 'granted')
    return `${name} permission: granted (read with a prompt-free system predicate).`;
  if (state === 'denied')
    return `${name} permission: not granted (read with a prompt-free system predicate).`;
  return `${name} permission: unknown (${reason ?? 'the prompt-free probe did not answer'}).`;
}

export function probeMacosPermissions(
  options: MacosPermissionProbeOptions = {},
): MacosPermissionReport {
  const platform = options.platform ?? process.platform;
  if (platform !== 'darwin') {
    const detail = 'Not a macOS host, so no macOS host permission applies.';
    return {
      applicable: false,
      accessibility: 'unknown',
      screenRecording: 'unknown',
      accessibilityDetail: detail,
      screenRecordingDetail: detail,
    };
  }
  let accessibility: MacosPermissionState = 'unknown';
  let screenRecording: MacosPermissionState = 'unknown';
  let reason: string | null = null;
  try {
    const parsed = JSON.parse(
      (options.run ?? defaultRun)(PROBE_SCRIPT),
    ) as Record<string, unknown>;
    if (typeof parsed['accessibility'] === 'boolean')
      accessibility = parsed['accessibility'] ? 'granted' : 'denied';
    else reason = 'the probe returned no Accessibility answer';
    if (typeof parsed['screenRecording'] === 'boolean')
      screenRecording = parsed['screenRecording'] ? 'granted' : 'denied';
    else reason = 'the probe returned no Screen Recording answer';
  } catch (error) {
    reason =
      error instanceof Error
        ? `the prompt-free probe failed: ${error.message.slice(0, 120)}`
        : 'the prompt-free probe failed';
  }
  return {
    applicable: true,
    accessibility,
    screenRecording,
    accessibilityDetail: stateLine('Accessibility', accessibility, reason),
    screenRecordingDetail: stateLine(
      'Screen Recording',
      screenRecording,
      reason,
    ),
  };
}
