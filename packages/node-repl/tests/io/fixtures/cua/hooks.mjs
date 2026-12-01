/**
 * @license
 * Copyright 2026 Qwen Team
 * SPDX-License-Identifier: Apache-2.0
 */

import { URL } from 'node:url';

const fake = new URL('./fake-cua.mjs', import.meta.url).href;

export async function resolve(specifier, context, next) {
  if (specifier === '@qwen-code/cua-sdk/runtime')
    return { url: fake, shortCircuit: true };
  return next(specifier, context);
}
