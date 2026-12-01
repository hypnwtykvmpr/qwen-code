/** SPDX-License-Identifier: Apache-2.0 */
import { resolve } from 'node:path';
import { describe, expect, it, vi } from 'vitest';
import type { CallToolResult } from '@modelcontextprotocol/sdk/types.js';
import { runDrainCli } from './drain-cli.js';
import type { DrainCliClient } from './drain-cli.js';
import { DrainControlTransportError } from './drain-control-transport.js';
import { formatToolResult } from './mcp-response.js';
import { failure, success } from './response.js';
import type { DrainStatus } from './types.js';

const requestId = `r1.777000.${'a'.repeat(32)}`;
const privateToken = 'f'.repeat(64);
const endpoint = {
  v: 1,
  installationId: 'installation',
  brokerInstance: 'broker',
  nonce: 'c'.repeat(32),
  endpoint: 'local-control',
  token: privateToken,
} satisfies Awaited<ReturnType<DrainCliClient['readEndpoint']>>;
const status: DrainStatus = {
  drainId: 'drain.123',
  requestId,
  brokerInstance: 'broker',
  state: 'cancelling',
  beganAt: '2026-01-01T00:00:00.000Z',
  deadlineAt: '2026-01-01T00:01:00.000Z',
  onDeadline: 'cancel',
  admission: 'stopped',
  committed: 'cancel',
  cleanup: {
    complete: false,
    pending: ['operation-a', 'operation-b'],
    scope: 'job',
    certainty: 'uncertain',
  },
  remaining: { operations: ['operation-a'], nextCursor: 'next-page', total: 2 },
  resultAt: '2026-01-01T00:00:10.000Z',
};
function fixture(
  call: DrainCliClient['call'] = async () => formatToolResult(success(status)),
) {
  const stdout: string[] = [];
  const stderr: string[] = [];
  const client: DrainCliClient = {
    readEndpoint: vi.fn(async () => structuredClone(endpoint)),
    call: vi.fn(call),
  };
  const options = {
    stateDirectory: resolve('fixture-state'),
    stdout: { write: (text: string) => stdout.push(text) },
    stderr: { write: (text: string) => stderr.push(text) },
    client,
  };
  return { client, options, stdout, stderr };
}

describe('existing-broker drain CLI', () => {
  it.each(['discovery', 'request'] as const)(
    'retains failed %s cleanup without repeating discovery or the command',
    async (stage) => {
      vi.useFakeTimers();
      try {
        let finishCleanup!: () => void;
        const held = new Promise<void>((resolve) => {
          finishCleanup = resolve;
        });
        const cleanup = vi
          .fn<() => Promise<void>>()
          .mockRejectedValueOnce(new Error('still owned'))
          .mockImplementation(() => held);
        const transportError = new DrainControlTransportError(
          privateToken,
          stage === 'discovery' ? 'proved' : 'uncertain',
          null,
          cleanup,
        );
        const f = fixture(async () => {
          throw transportError;
        });
        if (stage === 'discovery')
          vi.mocked(f.client.readEndpoint).mockRejectedValue(transportError);
        let completed = false;
        const run = runDrainCli(
          ['finish', '--drain-id', status.drainId, '--json'],
          f.options,
        ).then((result) => {
          completed = true;
          return result;
        });
        await vi.advanceTimersByTimeAsync(0);
        expect(completed).toBe(false);
        expect(cleanup).toHaveBeenCalledTimes(1);
        await vi.advanceTimersByTimeAsync(1000);
        expect(cleanup).toHaveBeenCalledTimes(2);
        await vi.advanceTimersByTimeAsync(2000);
        expect(completed).toBe(false);
        expect(cleanup).toHaveBeenCalledTimes(2);
        expect(vi.getTimerCount()).toBeGreaterThan(0);
        expect(f.client.readEndpoint).toHaveBeenCalledTimes(1);
        expect(f.client.call).toHaveBeenCalledTimes(
          stage === 'discovery' ? 0 : 1,
        );
        finishCleanup();
        expect(await run).toBe(stage === 'discovery' ? 3 : 1);
        expect(vi.getTimerCount()).toBe(0);
        expect(f.stdout).toHaveLength(1);
        expect(f.stdout.join('') + f.stderr.join('')).not.toContain(
          privateToken,
        );
      } finally {
        vi.useRealTimers();
      }
    },
  );
  it.each([
    {
      args: [
        'begin',
        '--deadline-ms',
        '1200',
        '--on-deadline',
        'abort',
        '--request-id',
        requestId,
      ],
      method: 'drain_begin',
      params: { deadlineMs: 1200, onDeadline: 'abort', requestId },
    },
    {
      args: ['status', '--drain-id', 'drain.123', '--cursor', 'next-page'],
      method: 'drain_status',
      params: { drainId: 'drain.123', cursor: 'next-page' },
    },
    {
      args: ['abort', '--drain-id', 'drain.123'],
      method: 'drain_abort',
      params: { drainId: 'drain.123' },
    },
    {
      args: ['finish', '--drain-id', 'drain.123'],
      method: 'drain_finish',
      params: { drainId: 'drain.123', cancelRemaining: false },
    },
    {
      args: ['finish', '--drain-id', 'drain.123', '--cancel-remaining'],
      method: 'drain_finish',
      params: { drainId: 'drain.123', cancelRemaining: true },
    },
    {
      args: ['resume', '--drain-id', 'drain.123'],
      method: 'drain_resume',
      params: { drainId: 'drain.123' },
    },
    {
      args: ['lookup', '--request-id', requestId],
      method: 'io_lookup',
      params: { requestId },
    },
  ])(
    'maps $method once to the existing endpoint',
    async ({ args, method, params }) => {
      const f = fixture(async () =>
        formatToolResult(
          success(
            method === 'io_lookup'
              ? { lookupKind: 'drain', drain: status }
              : status,
          ),
        ),
      );
      expect(
        await runDrainCli(
          [
            '--state-dir',
            'selected-state',
            ...args,
            '--timeout-ms=2500',
            '--json',
          ],
          f.options,
        ),
      ).toBe(0);
      expect(f.client.readEndpoint).toHaveBeenCalledExactlyOnceWith(
        resolve('selected-state'),
      );
      expect(f.client.call).toHaveBeenCalledExactlyOnceWith(
        endpoint,
        { id: 1, method, params },
        { timeoutMs: 2500 },
      );
      expect(JSON.parse(f.stdout.join('')).ok).toBe(true);
      expect(f.stdout.join('') + f.stderr.join('')).not.toContain(privateToken);
    },
  );

  it('mints from the broker retry scale and prints recovery identity before begin dispatch', async () => {
    const f = fixture(async (_endpoint, request, options) => {
      expect(options.timeoutMs).toBe(15000);
      if (request.method === 'capabilities')
        return formatToolResult(
          success({
            retryTimestamp: 777000,
            installationId: 'installation',
            brokerInstance: 'broker',
          }),
        );
      expect(request.method).toBe('drain_begin');
      expect(request.params['requestId']).toMatch(/^r1\.777000\.[a-f0-9]{32}$/);
      expect(f.stderr.join('')).toContain(
        `Request ID: ${request.params['requestId']}\n`,
      );
      expect(f.stdout).toHaveLength(0);
      return formatToolResult(
        success({ ...status, requestId: request.params['requestId'] }),
      );
    });
    expect(
      await runDrainCli(
        ['begin', '--deadline-ms', '1000', '--on-deadline', 'cancel', '--json'],
        f.options,
      ),
    ).toBe(0);
    expect(f.client.readEndpoint).toHaveBeenCalledTimes(1);
    expect(f.client.call).toHaveBeenCalledTimes(2);
    const calls = vi.mocked(f.client.call).mock.calls;
    expect(calls.map((call) => call[1].id)).toEqual([1, 2]);
    expect(JSON.parse(f.stdout.join('')).result.requestId).toBe(
      calls[1]![1].params['requestId'],
    );
  });

  it('keeps the minted request identity after an uncertain lost reply and never resends or leaks endpoint data', async () => {
    const f = fixture(async (_endpoint, request) => {
      if (request.method === 'capabilities')
        return formatToolResult(
          success({
            retryTimestamp: 777000,
            installationId: 'installation',
            brokerInstance: 'broker',
          }),
        );
      throw Object.assign(
        new Error(`private transport detail ${privateToken}`),
        { certainty: 'uncertain', requestId: request.id },
      );
    });
    expect(
      await runDrainCli(
        ['begin', '--deadline-ms', '1000', '--on-deadline', 'abort', '--json'],
        f.options,
      ),
    ).toBe(1);
    expect(f.client.call).toHaveBeenCalledTimes(2);
    const sentId = vi.mocked(f.client.call).mock.calls[1]![1].params[
      'requestId'
    ];
    const result = JSON.parse(f.stdout.join(''));
    expect(result).toMatchObject({
      ok: false,
      error: { certainty: 'uncertain' },
      recovery: { requestId: sentId, args: ['lookup', '--request-id', sentId] },
    });
    expect(f.stderr.join('')).toContain(`Request ID: ${sentId}\n`);
    expect(f.stdout.join('') + f.stderr.join('')).not.toContain(privateToken);
  });

  it.each([true, false])(
    'preserves retained failure status and cleanup certainty with json=%s',
    async (json) => {
      const returned = failure(
        {
          code: 'DRAIN_NOT_QUIESCENT',
          phase: 'drain',
          message: 'Captured cleanup remains pending.',
          retryable: true,
          certainty: 'uncertain',
          drainId: status.drainId,
        },
        null,
        { status },
      );
      const f = fixture(async () => formatToolResult(returned));
      expect(
        await runDrainCli(
          ['resume', '--drain-id', status.drainId, ...(json ? ['--json'] : [])],
          f.options,
        ),
      ).toBe(1);
      if (json)
        expect(JSON.parse(f.stdout.join(''))).toEqual(
          JSON.parse(JSON.stringify(returned)),
        );
      else {
        expect(f.stdout.join('')).toContain('DRAIN_NOT_QUIESCENT');
        expect(f.stdout.join('')).toContain('certainty: uncertain');
        expect(f.stdout.join('')).toContain('Remaining: 2');
        expect(f.stdout.join('')).toContain(
          JSON.stringify(status.cleanup.pending),
        );
        expect(f.stdout.join('')).toContain('next-page');
      }
      expect(f.stderr.join('')).toContain(
        JSON.stringify(['status', '--drain-id', status.drainId]),
      );
      expect(f.client.call).toHaveBeenCalledTimes(1);
    },
  );

  it('does not remint or retry even a proved expired supplied request', async () => {
    const f = fixture(async () =>
      formatToolResult(
        failure({
          code: 'REQUEST_EXPIRED',
          phase: 'admission',
          message: 'Request expired.',
          retryable: false,
          certainty: 'proved',
        }),
      ),
    );
    expect(
      await runDrainCli(
        [
          'begin',
          '--request-id',
          requestId,
          '--deadline-ms',
          '1000',
          '--on-deadline',
          'abort',
        ],
        f.options,
      ),
    ).toBe(1);
    expect(f.client.call).toHaveBeenCalledTimes(1);
    expect(vi.mocked(f.client.call).mock.calls[0]![1].params['requestId']).toBe(
      requestId,
    );
    expect(f.stderr.join('')).toContain(requestId);
  });

  it.each(['ENOENT', 'EACCES'])(
    'reports discovery %s without calling a broker or exposing raw errors',
    async (code) => {
      const f = fixture();
      vi.mocked(f.client.readEndpoint).mockRejectedValue(
        Object.assign(new Error(privateToken), { code }),
      );
      expect(
        await runDrainCli(
          ['status', '--drain-id', status.drainId, '--json'],
          f.options,
        ),
      ).toBe(code === 'EACCES' ? 4 : 3);
      expect(f.client.call).not.toHaveBeenCalled();
      expect(JSON.parse(f.stdout.join('')).error.certainty).toBe('proved');
      expect(f.stdout.join('') + f.stderr.join('')).not.toContain(privateToken);
    },
  );

  it.each([
    ['begin', '--deadline-ms', '0', '--on-deadline', 'abort'],
    ['begin', '--deadline-ms', '1', '--on-deadline', 'later'],
    ['status', '--drain-id', status.drainId, '--timeout-ms', '999'],
    ['status', '--drain-id', status.drainId, '--timeout-ms', '60001'],
    ['status', '--drain-id', status.drainId, '--drain-id', 'other'],
    ['status', '--drain-id', status.drainId, '--cancel-remaining'],
    ['finish', '--drain-id', status.drainId, '--cancel-remaining=false'],
    ['lookup'],
    [
      'begin',
      '--deadline-ms',
      '1',
      '--on-deadline',
      'abort',
      '--request-id',
      'invalid',
    ],
    ['status', '--drain-id', status.drainId, '--unknown'],
  ])(
    'rejects malformed argument vector before endpoint discovery: %j',
    async (...args) => {
      const f = fixture();
      expect(await runDrainCli(args, f.options)).toBe(2);
      expect(f.client.readEndpoint).not.toHaveBeenCalled();
      expect(f.client.call).not.toHaveBeenCalled();
    },
  );

  it('does not dispatch begin when broker-scale capabilities are malformed or from another incarnation', async () => {
    const f = fixture(async () =>
      formatToolResult(
        success({
          retryTimestamp: 777000,
          installationId: 'installation',
          brokerInstance: 'other-broker',
        }),
      ),
    );
    expect(
      await runDrainCli(
        ['begin', '--deadline-ms', '1000', '--on-deadline', 'abort', '--json'],
        f.options,
      ),
    ).toBe(1);
    expect(f.client.call).toHaveBeenCalledTimes(1);
    expect(f.stderr.join('')).not.toContain('Request ID:');
    expect(JSON.parse(f.stdout.join('')).error.code).toBe('PROTOCOL_VIOLATION');
  });

  it('treats a malformed reply after a mutating request as uncertain without replay', async () => {
    const f = fixture(
      async () =>
        ({
          content: [{ type: 'text', text: 'unstructured' }],
        }) satisfies CallToolResult,
    );
    expect(
      await runDrainCli(
        ['finish', '--drain-id', status.drainId, '--json'],
        f.options,
      ),
    ).toBe(1);
    expect(f.client.call).toHaveBeenCalledTimes(1);
    expect(JSON.parse(f.stdout.join(''))).toMatchObject({
      ok: false,
      error: { code: 'PROTOCOL_VIOLATION', certainty: 'uncertain' },
      recovery: { drainId: status.drainId },
    });
  });

  it('prints help without discovering or creating anything', async () => {
    const f = fixture();
    expect(await runDrainCli(['--help'], f.options)).toBe(0);
    expect(f.stdout.join('')).toContain('lookup --request-id');
    expect(f.client.readEndpoint).not.toHaveBeenCalled();
    expect(f.client.call).not.toHaveBeenCalled();
  });

  it('never sends begin when its recovery identity cannot be written', async () => {
    const f = fixture();
    const stderr = {
      write: vi.fn(() => {
        throw new Error(privateToken);
      }),
    };
    expect(
      await runDrainCli(
        [
          'begin',
          '--request-id',
          requestId,
          '--deadline-ms',
          '1000',
          '--on-deadline',
          'abort',
          '--json',
        ],
        { ...f.options, stderr },
      ),
    ).toBe(1);
    expect(f.client.call).not.toHaveBeenCalled();
    expect(f.stdout.join('')).not.toContain(privateToken);
  });

  it('returns failure without resending when final output cannot be written', async () => {
    const f = fixture();
    const stdout = {
      write: vi.fn(() => {
        throw new Error(privateToken);
      }),
    };
    expect(
      await runDrainCli(['finish', '--drain-id', status.drainId, '--json'], {
        ...f.options,
        stdout,
      }),
    ).toBe(1);
    expect(f.client.call).toHaveBeenCalledTimes(1);
    expect(f.stderr.join('')).not.toContain(privateToken);
  });

  it('does not invent no-send proof after an unknown read-call failure', async () => {
    const f = fixture(async () => {
      throw new Error(privateToken);
    });
    expect(
      await runDrainCli(
        ['status', '--drain-id', status.drainId, '--json'],
        f.options,
      ),
    ).toBe(1);
    expect(JSON.parse(f.stdout.join('')).error.certainty).toBe('uncertain');
    expect(f.client.call).toHaveBeenCalledTimes(1);
  });

  it('preserves a transport no-send proof even after attempting a mutation', async () => {
    const f = fixture(async () => {
      throw Object.assign(new Error(privateToken), { certainty: 'proved' });
    });
    expect(
      await runDrainCli(
        ['finish', '--drain-id', status.drainId, '--json'],
        f.options,
      ),
    ).toBe(3);
    expect(JSON.parse(f.stdout.join('')).error.certainty).toBe('proved');
    expect(f.client.call).toHaveBeenCalledTimes(1);
  });

  it('preserves an unknown-or-expired lookup result without sending begin', async () => {
    const result = success({ lookupKind: 'unknown-or-expired', requestId });
    const f = fixture(async () => formatToolResult(result));
    expect(
      await runDrainCli(
        ['lookup', '--request-id', requestId, '--json'],
        f.options,
      ),
    ).toBe(0);
    expect(JSON.parse(f.stdout.join(''))).toEqual(
      JSON.parse(JSON.stringify(result)),
    );
    expect(f.client.call).toHaveBeenCalledTimes(1);
  });

  it('does not report an unrecognized lookup shape as success', async () => {
    const f = fixture(async () =>
      formatToolResult(success({ lookupKind: 'unexpected' })),
    );
    expect(
      await runDrainCli(
        ['lookup', '--request-id', requestId, '--json'],
        f.options,
      ),
    ).toBe(1);
    expect(JSON.parse(f.stdout.join('')).error.code).toBe('PROTOCOL_VIOLATION');
    expect(f.client.call).toHaveBeenCalledTimes(1);
  });
});
