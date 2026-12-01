/**
 * @license
 * Copyright 2026 Qwen Team
 * SPDX-License-Identifier: Apache-2.0
 */

/**
 * Linux display attribution for the desktop capability report (CUA-06).
 *
 * X11 and native Wayland are reported separately, and XWayland is reported as
 * its own derived state: an X11 session on a host that also has a Wayland
 * compositor is the XWayland configuration. The derivation is named as such; no
 * socket is opened, no desktop call is made and no native Wayland operation is
 * claimed. DISPLAY and XAUTHORITY are diagnosed without printing the path or any
 * secret: only set/unset and the XAUTHORITY file's presence are reported.
 */

import { existsSync } from 'node:fs';

export type Availability = 'available' | 'unavailable';
export type XWaylandState = 'present' | 'absent' | 'unknown';

export interface LinuxDisplayReport {
  readonly applicable: boolean;
  readonly x11: Availability;
  readonly xwayland: XWaylandState;
  readonly wayland: Availability;
  /** One bounded sentence per state; no path or secret value is included. */
  readonly x11Detail: string;
  readonly xwaylandDetail: string;
  readonly waylandDetail: string;
}

const DISPLAY_PATTERN = /^(?:[A-Za-z0-9._-]+|unix)?:[0-9]+(?:\.[0-9]+)?$/;

export interface LinuxDisplayProbeOptions {
  readonly platform?: NodeJS.Platform;
  readonly env?: Readonly<Record<string, string | undefined>>;
  /** Test seam: reports whether the XAUTHORITY file exists. */
  readonly fileExists?: (path: string) => boolean;
}

export function probeLinuxDisplay(
  options: LinuxDisplayProbeOptions = {},
): LinuxDisplayReport {
  const platform = options.platform ?? process.platform;
  const env = options.env ?? process.env;
  if (platform !== 'linux') {
    const detail = 'Not a Linux host, so no Linux display state applies.';
    return {
      applicable: false,
      x11: 'unavailable',
      xwayland: 'unknown',
      wayland: 'unavailable',
      x11Detail: detail,
      xwaylandDetail: detail,
      waylandDetail: detail,
    };
  }
  const display = env['DISPLAY'] ?? '';
  const X11 = DISPLAY_PATTERN.test(display) ? 'available' : 'unavailable';
  const waylandDisplay = env['WAYLAND_DISPLAY'] ?? '';
  const wayland = waylandDisplay.length > 0 ? 'available' : 'unavailable';
  const xwayland: XWaylandState =
    X11 === 'unavailable'
      ? 'unknown'
      : wayland === 'available'
        ? 'present'
        : 'absent';

  const authorityPath = env['XAUTHORITY'] ?? '';
  const authority =
    authorityPath.length === 0
      ? 'XAUTHORITY is unset'
      : (options.fileExists ?? existsSync)(authorityPath)
        ? 'XAUTHORITY names an existing file'
        : 'XAUTHORITY names no existing file';

  return {
    applicable: true,
    x11: X11,
    xwayland,
    wayland,
    x11Detail:
      X11 === 'available'
        ? `X11: available (DISPLAY is a well-formed local display; ${authority}).`
        : `X11: unavailable (DISPLAY is unset or not a well-formed local display; ${authority}).`,
    xwaylandDetail:
      xwayland === 'present'
        ? 'XWayland: present (derived from a well-formed DISPLAY together with a Wayland compositor; this is a configuration derivation, not a socket probe).'
        : xwayland === 'absent'
          ? 'XWayland: absent (a well-formed DISPLAY exists and no Wayland compositor is set).'
          : 'XWayland: unknown (no well-formed DISPLAY, so the X path is not attributed).',
    waylandDetail:
      wayland === 'available'
        ? 'Native Wayland: reported separately; a native Wayland desktop operation is unsupported and is never served through X11 or XWayland.'
        : 'Native Wayland: no Wayland compositor is set; a native Wayland desktop operation remains unsupported.',
  };
}
