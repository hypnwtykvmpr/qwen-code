/**
 * @license
 * Copyright 2026 Qwen Team
 * SPDX-License-Identifier: Apache-2.0
 */

/**
 * A second desktop lease coordinator in its own process, standing for a broker
 * in another login session. It loads the provisioned addon named by
 * `CUA_LOCK_ADDON`, injects the login named by `CUA_LOGIN` through the
 * coordinator's test-only identity seam, acquires once and prints the outcome
 * as one JSON line. With `CUA_HOLD=1` it keeps the lease until it is killed.
 */

import { createRequire } from 'node:module';
import process from 'node:process';

import { DesktopLeaseCoordinator } from '../../../../src/io/desktop-lease.js';
import { captureDesktopLock } from '../../../../src/io/native-ownership.js';

const require = createRequire(import.meta.url);
const addon = require(String(process.env['CUA_LOCK_ADDON'])) as Record<
  string,
  unknown
>;
const lock = captureDesktopLock(addon);
if (lock === undefined) {
  process.stdout.write(JSON.stringify({ ok: false, reason: 'no lock' }) + '\n');
  process.exit(3);
}
const loginSession = String(process.env['CUA_LOGIN']);
const coordinator = new DesktopLeaseCoordinator({
  hostId: 'holder-host',
  brokerInstance: `holder-broker-${process.pid}`,
  now: () => Date.now(),
  capabilities: () => ({ features: {} }) as never,
  lock,
  lockScope: String(process.env['CUA_LOCK_SCOPE']),
  identitySource: () => ({ loginSession, display: '' }),
});
const outcome = await coordinator.acquire({
  requestId: 'holder-request',
  caller: { sessionId: String(process.env['CUA_SESSION']), generation: 1 },
});
process.stdout.write(JSON.stringify(outcome) + '\n');
if (process.env['CUA_HOLD'] === '1' && outcome.ok) setInterval(() => {}, 1000);
else coordinator.dispose();
