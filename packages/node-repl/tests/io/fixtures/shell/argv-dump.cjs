/**
 * @license
 * Copyright 2026 Qwen Team
 * SPDX-License-Identifier: Apache-2.0
 */

/**
 * argv/environment dump child for the SHL acceptance cases.
 *
 * Prints one ASCII-only JSON line: the exact argv elements after the script,
 * the cwd, and the environment entries whose names start with the prefix
 * given in ARGV_DUMP_PREFIX (default "SHLX_"). Every non-ASCII code unit is
 * escaped, so the line is independent of any console code page and a lone
 * surrogate survives as its own escape.
 */

'use strict';

const prefix = process.env.ARGV_DUMP_PREFIX || 'SHLX_';
const env = {};
for (const [key, value] of Object.entries(process.env)) {
  if (key.toUpperCase().startsWith(prefix.toUpperCase())) env[key] = value;
}
const body = JSON.stringify({
  argv: process.argv.slice(2),
  cwd: process.cwd(),
  env,
});
let ascii = '';
for (let index = 0; index < body.length; index += 1) {
  const unit = body.charCodeAt(index);
  ascii +=
    unit < 0x80 ? body[index] : '\\u' + unit.toString(16).padStart(4, '0');
}
process.stdout.write('ARGV-DUMP ' + ascii + '\n');
