/**
 * @license
 * Copyright 2026 Qwen Team
 * SPDX-License-Identifier: Apache-2.0
 */

/**
 * PTY-05.1 ssh-regression fixture: the remote side of the redirected-SSH
 * regression when the endpoint's shell is not POSIX (Windows cmd or
 * PowerShell). Every mode is harmless and ends on its own:
 *
 *   echo <token>                    print the token and exit 0
 *   redirected <token> <ms> <code>  print the token, leave a detached child with
 *                                   redirected (ignored) output alive for <ms>,
 *                                   exit <code> at once
 *   holder <token> <ms>             print <token>-root, leave a detached child
 *                                   that inherits stdout, prints <token>-late
 *                                   after <ms> and then exits; the root exits 0
 *   hang <token> <ms>               print the token and stay alive for <ms>
 *   flood <bytes> <token>           write <bytes> filler bytes, then the token
 *   cat                             copy stdin to stdout byte for byte
 *   emit <bytes> <seed>             write the seeded binary payload
 */
'use strict';

const { spawn } = require('node:child_process');
const fs = require('node:fs');

const [mode, ...args] = process.argv.slice(2);

function writeAll(text) {
  fs.writeSync(1, text);
}

switch (mode) {
  case 'echo':
    writeAll(`${args[0]}\n`);
    break;
  case 'redirected': {
    const [token, ms, code] = args;
    spawn(process.execPath, ['-e', `setTimeout(()=>{},${Number(ms)})`], {
      stdio: 'ignore',
      detached: true,
      windowsHide: true,
    }).unref();
    writeAll(`${token}\n`);
    process.exitCode = Number(code);
    break;
  }
  case 'holder': {
    const [token, ms] = args;
    writeAll(`${token}-root\n`);
    spawn(
      process.execPath,
      [
        '-e',
        `setTimeout(()=>require('fs').writeSync(1,${JSON.stringify(
          `${token}-late\n`,
        )}),${Number(ms)})`,
      ],
      {
        stdio: ['ignore', 'inherit', 'ignore'],
        detached: true,
        windowsHide: true,
      },
    ).unref();
    break;
  }
  case 'hang': {
    const [token, ms] = args;
    writeAll(`${token}\n`);
    setTimeout(() => {}, Number(ms));
    break;
  }
  case 'flood': {
    const [bytes, token] = args;
    const chunk = Buffer.alloc(65_536, 0x78);
    let left = Number(bytes);
    while (left > 0) {
      const size = Math.min(left, chunk.length);
      fs.writeSync(1, chunk, 0, size);
      left -= size;
    }
    writeAll(`${token}\n`);
    break;
  }
  case 'cat':
    process.stdin.pipe(process.stdout);
    break;
  case 'emit': {
    // The seeded payload of tests/io/fixtures/byt/harness.ts seededPayload,
    // reproduced exactly: xorshift32 bytes, a U+1F600 and a NUL straddling
    // every 64 KiB boundary, and NUL CR LF LF at the start.
    const n = Number(args[0]);
    const out = Buffer.alloc(n);
    let s = Number(args[1]) >>> 0 || 0x9e3779b9;
    for (let i = 0; i < n; i += 1) {
      s ^= s << 13;
      s >>>= 0;
      s ^= s >>> 17;
      s ^= s << 5;
      s >>>= 0;
      out[i] = s & 0xff;
    }
    const smile = Buffer.from('\u{1F600}', 'utf8');
    for (let b = 65_536; b < n; b += 65_536) {
      smile.copy(out, b - 2, 0, Math.min(4, n - b + 2));
      if (b - 3 >= 0) out[b - 3] = 0;
    }
    if (n >= 4) {
      out[0] = 0;
      out[1] = 0x0d;
      out[2] = 0x0a;
      out[3] = 0x0a;
    }
    let offset = 0;
    while (offset < n) offset += fs.writeSync(1, out, offset, n - offset);
    break;
  }
  default:
    process.stderr.write(`unknown mode ${String(mode)}\n`);
    process.exitCode = 2;
}
