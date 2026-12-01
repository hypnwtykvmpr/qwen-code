/**
 * @license
 * Copyright 2026 Qwen Team
 * SPDX-License-Identifier: Apache-2.0
 */

/**
 * ACCEPTANCE SHL-06.win, PowerShell 7 slot (defect D15).
 *
 * A byte-mode pwsh run reports the `utf-8` decoder, so the retained stdout and
 * stderr bytes must be UTF-8. A hidden console created at the host's OEM code
 * page made .NET encode them with that page instead (for example `é` as 0x82).
 * Every assertion drives the real MCP surface of a broker with the provisioned
 * native bundle; the child is a real pwsh process chosen by the product.
 */

import fs from 'node:fs';
import path from 'node:path';

import { afterAll, describe, expect, it } from 'vitest';
import {
  explain,
  startCapBroker,
  type CapBroker,
} from './fixtures/cap/harness.js';
import type {
  ReadToolResult,
  RunResult,
  WaitResult,
} from '../../src/io/operations.js';
import type { IoSpec, OperationStatus } from '../../src/io/types.js';

let shared: Promise<CapBroker> | null = null;
const broker = (): Promise<CapBroker> => (shared ??= startCapBroker());

afterAll(async () => {
  if (shared !== null)
    await shared.then((value) => value.close()).catch(() => undefined);
  shared = null;
});

type OutKind = 'process-stdout' | 'process-stderr';

function streamOf(status: OperationStatus, kind: OutKind) {
  const stream = status.streams.find((entry) => entry.stream.kind === kind);
  expect(stream).toBeDefined();
  return stream!;
}

async function read(
  b: CapBroker,
  status: OperationStatus,
  kind: OutKind,
  decoder: 'bytes' | 'utf-8',
  cursor = 0,
) {
  return b.call<ReadToolResult>('io_read', {
    session: await b.session(),
    selector: {
      operation: status.operationId,
      streamNumber: streamOf(status, kind).stream.streamNumber,
      direction: 'out',
    },
    cursor,
    maxBytes: 65_536,
    decoder,
  });
}

async function rawBytes(
  b: CapBroker,
  status: OperationStatus,
  kind: OutKind,
): Promise<Buffer> {
  const final = streamOf(status, kind).finalOffset ?? 0;
  const chunks: Buffer[] = [];
  let cursor = 0;
  while (cursor < final) {
    const page = await read(b, status, kind, 'bytes', cursor);
    if (!page.ok) throw new Error(`raw read failed: ${page.error.code}`);
    expect(page.result.encoding).toBe('base64');
    chunks.push(Buffer.from(page.result.data, 'base64'));
    expect(page.result.cursor).toBeGreaterThan(cursor);
    cursor = page.result.cursor;
  }
  return Buffer.concat(chunks);
}

async function runToSettlement(
  b: CapBroker,
  spec: Record<string, unknown>,
): Promise<OperationStatus> {
  const session = await b.session();
  const started = await b.call<RunResult>('io_run', {
    session,
    requestId: b.requestId(),
    spec,
    waitMs: 500,
  });
  if (!started.ok)
    throw new Error(
      `io_run failed: ${started.error.code} ${started.error.message}`,
    );
  const operation = started.result.operation.operationId;
  const deadline = Date.now() + 120_000;
  let version: number | undefined;
  while (Date.now() < deadline) {
    const waited = await b.ok<WaitResult>('io_wait', {
      session,
      operation,
      maxWaitMs: 5_000,
      ...(version === undefined ? {} : { afterVersion: version }),
    });
    if (waited.status.terminal !== null && waited.status.cleanupComplete)
      return waited.status;
    version = waited.status.version;
  }
  throw new Error(`operation ${operation} never settled`);
}

const windowsHost = process.platform === 'win32';

/** True when the real pwsh engine is installed: on PATH or in the standard location. */
function whichPwsh(): boolean {
  const onPath = (process.env['Path'] ?? process.env['PATH'] ?? '')
    .split(path.delimiter)
    .filter((entry) => entry.length > 0)
    .some((entry) => {
      try {
        return (
          fs.existsSync(path.join(entry, 'pwsh.exe')) ||
          fs.existsSync(path.join(entry, 'pwsh'))
        );
      } catch {
        return false;
      }
    });
  if (onPath) return true;
  return fs.existsSync(
    path.join(
      process.env['ProgramFiles'] ?? 'C:\Program Files',
      'PowerShell',
      '7',
      'pwsh.exe',
    ),
  );
}

describe('SHL-06.win pwsh clause host applicability', () => {
  it('registers the pwsh encoding clause only on a Windows host', () => {
    if (windowsHost) {
      // The clause drives the real pwsh engine: its executable must be
      // installed on the qualification host.
      expect(whichPwsh()).toBe(true);
    } else {
      expect(['linux', 'darwin']).toContain(process.platform);
    }
    if (!windowsHost) expect(['linux', 'darwin']).toContain(process.platform);
  });
});

if (windowsHost)
  describe('SHL-06.win pwsh output bytes match the reported utf-8 decoder [D15]', () => {
    // Latin-1 range (two UTF-8 bytes, a different single OEM byte) and a CJK
    // ideograph (three UTF-8 bytes, absent from OEM code pages).
    const sample = 'éü漢';
    // The script builds the sample from code points so its own source encoding
    // cannot influence the result.
    const script =
      '$s = [string]::new([char[]]@(0x00e9, 0x00fc, 0x6f22))\n' +
      '[Console]::Out.Write($s + "`n")\n' +
      '[Console]::Out.Write("cp=" + [Console]::OutputEncoding.CodePage + "/" + [Console]::InputEncoding.CodePage + "`n")\n' +
      '[Console]::Error.Write($s + "`n")\n' +
      'exit 0\n';

    it('writes UTF-8 on stdout and stderr and reads back strictly as utf-8', async () => {
      expect(process.platform).toBe('win32');
      const b = await broker();
      const plan = await explain(b, {
        kind: 'shell',
        engine: 'pwsh',
        mode: 'script',
        script,
      } as IoSpec);
      expect(plan['decoder']).toBe('utf-8');

      const status = await runToSettlement(b, {
        kind: 'shell',
        engine: 'pwsh',
        mode: 'script',
        script,
      });
      expect(status.resolved.decoder).toBe('utf-8');
      expect(status.terminal).toBe('succeeded');
      expect(status.terminalCause).toMatchObject({
        kind: 'exited',
        exitCode: 0,
      });

      const stdout = await rawBytes(b, status, 'process-stdout');
      const stderr = await rawBytes(b, status, 'process-stderr');
      const expectedStdout = Buffer.from(`${sample}\ncp=65001/65001\n`, 'utf8');
      const expectedStderr = Buffer.from(`${sample}\n`, 'utf8');
      expect(stdout.toString('hex')).toBe(expectedStdout.toString('hex'));
      expect(stderr.toString('hex')).toBe(expectedStderr.toString('hex'));

      for (const [kind, text] of [
        ['process-stdout', `${sample}\ncp=65001/65001\n`],
        ['process-stderr', `${sample}\n`],
      ] as const) {
        const strict = await read(b, status, kind, 'utf-8');
        if (!strict.ok)
          throw new Error(`strict utf-8 read failed: ${strict.error.code}`);
        expect(strict.result.data).toBe(text);
      }
    });
  });
