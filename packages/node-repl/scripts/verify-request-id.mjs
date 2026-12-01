/**
 * @license
 * Copyright 2026 Qwen Team
 * SPDX-License-Identifier: Apache-2.0
 */

import { randomBytes } from 'node:crypto';

export function verifyRequestId(retryTimestamp, entropy = randomBytes(16)) {
  if (!Number.isSafeInteger(retryTimestamp) || retryTimestamp < 0) {
    throw new Error(`invalid retry timestamp ${retryTimestamp}`);
  }
  const hex = Buffer.from(entropy).toString('hex').padEnd(32, '0').slice(0, 32);
  return `r1.${retryTimestamp}.${hex}`;
}

export function nativeSettlementFailure(status) {
  if (
    status?.terminal === 'succeeded' &&
    status.cleanupComplete === true &&
    status.outputComplete === true &&
    status.cleanupCertainty === 'proved'
  ) {
    return null;
  }
  return `native operation did not settle with proved cleanup: ${JSON.stringify(status)}`;
}
