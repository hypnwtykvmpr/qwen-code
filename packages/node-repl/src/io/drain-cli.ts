/** SPDX-License-Identifier: Apache-2.0 */
import { randomBytes } from 'node:crypto';
import { resolve } from 'node:path';
import type { CallToolResult } from '@modelcontextprotocol/sdk/types.js';
import {
  callDrainControlEndpoint,
  DrainControlTransportError,
  readDrainControlEndpoint,
} from './drain-control-transport.js';
import type { DrainStatus } from './types.js';
import {
  isExactU64,
  isPlainObject,
  isRequestId,
  isToolResultEnvelope,
} from './validation.js';
import type { ToolResultEnvelopeShape } from './validation.js';

export interface DrainCliClient {
  readonly readEndpoint: typeof readDrainControlEndpoint;
  readonly call: (
    ...args: Parameters<typeof callDrainControlEndpoint>
  ) => Promise<CallToolResult>;
}
export interface DrainCliOptions {
  /** Already resolved by the executable; an explicit --state-dir overrides it. */
  readonly stateDirectory: string;
  readonly stdout: { write(text: string): unknown };
  readonly stderr: { write(text: string): unknown };
  readonly client?: DrainCliClient;
}

const USAGE = `Usage: node-repl-io-experimental drain <command> [options]
  begin --deadline-ms N --on-deadline abort|cancel [--request-id ID]
  status --drain-id ID [--cursor CURSOR]
  abort --drain-id ID
  finish --drain-id ID [--cancel-remaining]
  resume --drain-id ID
  lookup --request-id ID
Options: --state-dir DIRECTORY --timeout-ms N --json --help
Timeout: 15000 ms by default; 1000..60000 ms when supplied.
Connects to the existing broker. Requests are sent once.
`;

type Command = 'begin' | 'status' | 'abort' | 'finish' | 'resume' | 'lookup';
type Request = Parameters<DrainCliClient['call']>[1];
interface Parsed {
  command: Command;
  directory: string;
  timeoutMs: number;
  json: boolean;
  params: Record<string, unknown>;
}
interface Recovery {
  readonly requestId?: string;
  readonly drainId?: string;
}
class UsageError extends Error {}
class ReplyError extends Error {}
const identity = (value: unknown): value is string =>
  typeof value === 'string' &&
  value.length > 0 &&
  Buffer.byteLength(value) <= 256 &&
  !value.includes('\0');

function integer(
  value: string | undefined,
  minimum: number,
  maximum: number,
): number {
  if (value === undefined || !/^(0|[1-9][0-9]*)$/.test(value))
    throw new UsageError('Expected an exact integer option.');
  const parsed = Number(value);
  if (!Number.isSafeInteger(parsed) || parsed < minimum || parsed > maximum)
    throw new UsageError('Numeric option is outside its supported range.');
  return parsed;
}
function parse(args: readonly string[], stateDirectory: string): Parsed | null {
  if (args.length === 1 && (args[0] === '--help' || args[0] === 'help'))
    return null;
  const values = new Map<string, string>();
  const switches = new Set<string>();
  let command: Command | undefined;
  for (let index = 0; index < args.length; index++) {
    const arg = args[index]!;
    if (!arg.startsWith('--')) {
      if (
        command !== undefined ||
        !['begin', 'status', 'abort', 'finish', 'resume', 'lookup'].includes(
          arg,
        )
      )
        throw new UsageError('Expected one drain command and named options.');
      command = arg as Command;
      continue;
    }
    const equal = arg.indexOf('=');
    const flag = equal < 0 ? arg : arg.slice(0, equal);
    if (values.has(flag) || switches.has(flag))
      throw new UsageError('Duplicate option.');
    if (flag === '--json' || flag === '--cancel-remaining') {
      if (equal >= 0)
        throw new UsageError('Boolean flags do not take a value.');
      switches.add(flag);
      continue;
    }
    if (
      ![
        '--state-dir',
        '--timeout-ms',
        '--deadline-ms',
        '--on-deadline',
        '--request-id',
        '--drain-id',
        '--cursor',
      ].includes(flag)
    )
      throw new UsageError('Unknown drain option.');
    const value = equal < 0 ? args[++index] : arg.slice(equal + 1);
    if (
      value === undefined ||
      value.length === 0 ||
      value.includes('\0') ||
      (equal < 0 && value.startsWith('--'))
    )
      throw new UsageError('Option requires a nonempty value.');
    values.set(flag, value);
  }
  if (command === undefined)
    throw new UsageError('A drain command is required.');
  const permitted = new Set([
    '--state-dir',
    '--timeout-ms',
    '--json',
    ...(command === 'begin'
      ? ['--deadline-ms', '--on-deadline', '--request-id']
      : command === 'lookup'
        ? ['--request-id']
        : command === 'status'
          ? ['--drain-id', '--cursor']
          : command === 'finish'
            ? ['--drain-id', '--cancel-remaining']
            : ['--drain-id']),
  ]);
  if ([...values.keys(), ...switches].some((flag) => !permitted.has(flag)))
    throw new UsageError('Option does not apply to this drain command.');
  const params: Record<string, unknown> = {};
  if (command === 'begin') {
    params['deadlineMs'] = integer(
      values.get('--deadline-ms'),
      1,
      Number.MAX_SAFE_INTEGER,
    );
    const mode = values.get('--on-deadline');
    if (mode !== 'abort' && mode !== 'cancel')
      throw new UsageError('--on-deadline must be abort or cancel.');
    params['onDeadline'] = mode;
  }
  if (command === 'begin' || command === 'lookup') {
    const requestId = values.get('--request-id');
    if (requestId !== undefined && !isRequestId(requestId))
      throw new UsageError('Invalid request ID.');
    if (command === 'lookup' && requestId === undefined)
      throw new UsageError('--request-id is required for lookup.');
    if (requestId !== undefined) params['requestId'] = requestId;
  } else {
    const drainId = values.get('--drain-id');
    if (!identity(drainId))
      throw new UsageError('--drain-id requires a bounded drain identity.');
    params['drainId'] = drainId;
  }
  if (command === 'status' && values.has('--cursor')) {
    const cursor = values.get('--cursor')!;
    if (cursor.length > 4096)
      throw new UsageError('Cursor exceeds its supported bound.');
    params['cursor'] = cursor;
  }
  if (command === 'finish')
    params['cancelRemaining'] = switches.has('--cancel-remaining');
  const directory = values.get('--state-dir') ?? stateDirectory;
  if (
    typeof directory !== 'string' ||
    directory.length === 0 ||
    directory.includes('\0')
  )
    throw new UsageError('A state directory is required.');
  return {
    command,
    directory: resolve(directory),
    timeoutMs: values.has('--timeout-ms')
      ? integer(values.get('--timeout-ms'), 1000, 60000)
      : 15000,
    json: switches.has('--json'),
    params,
  };
}

function envelope(reply: unknown): ToolResultEnvelopeShape {
  if (
    !isPlainObject(reply) ||
    !isToolResultEnvelope(reply['structuredContent'], {
      // The transport has already bounded the encoded reply. These are shape checks.
      maxAlternatives: Number.MAX_SAFE_INTEGER,
      maxGapRanges: 0,
      maxPreviewStreams: 0,
    })
  )
    throw new ReplyError('Broker returned no valid structured result.');
  return reply['structuredContent'];
}
function drainStatus(value: unknown): value is DrainStatus {
  if (
    !isPlainObject(value) ||
    !identity(value['drainId']) ||
    !isRequestId(value['requestId']) ||
    ![
      'stopping',
      'stopped',
      'cancelling',
      'resuming',
      'finished',
      'aborted',
      'reconciled',
      'lost',
    ].includes(String(value['state'])) ||
    !['none', 'abort', 'cancel', 'finish'].includes(
      String(value['committed']),
    ) ||
    !['open', 'stopped', 'resuming'].includes(String(value['admission'])) ||
    typeof value['deadlineAt'] !== 'string' ||
    !isPlainObject(value['cleanup']) ||
    !isPlainObject(value['remaining'])
  )
    return false;
  const cleanup = value['cleanup'];
  const remaining = value['remaining'];
  return (
    typeof cleanup['complete'] === 'boolean' &&
    ['proved', 'uncertain'].includes(String(cleanup['certainty'])) &&
    (cleanup['scope'] === null ||
      ['job', 'cgroup', 'process-group'].includes(String(cleanup['scope']))) &&
    Array.isArray(cleanup['pending']) &&
    cleanup['pending'].every(identity) &&
    Array.isArray(remaining['operations']) &&
    remaining['operations'].every(identity) &&
    isExactU64(remaining['total']) &&
    (remaining['nextCursor'] === null ||
      typeof remaining['nextCursor'] === 'string')
  );
}
function selectedStatus(result: ToolResultEnvelopeShape): DrainStatus | null {
  const value = result.ok ? result.result : result.status;
  if (drainStatus(value)) return value;
  return result.ok &&
    isPlainObject(value) &&
    value['lookupKind'] === 'drain' &&
    drainStatus(value['drain'])
    ? value['drain']
    : null;
}
function recoveryArgs(recovery: Recovery): string[] | null {
  return recovery.drainId !== undefined
    ? ['status', '--drain-id', recovery.drainId]
    : recovery.requestId !== undefined
      ? ['lookup', '--request-id', recovery.requestId]
      : null;
}
function statusText(status: DrainStatus): string {
  return `Drain: ${JSON.stringify(status.drainId)}\nRequest ID: ${status.requestId}\nState: ${status.state}; decision: ${status.committed}; admission: ${status.admission}\nDeadline: ${status.deadlineAt}\nRemaining: ${status.remaining.total}; page: ${JSON.stringify(status.remaining.operations)}\nCleanup: ${status.cleanup.complete ? 'complete' : 'pending'}; certainty: ${status.cleanup.certainty}; scope: ${status.cleanup.scope ?? 'unknown'}\nPending: ${JSON.stringify(status.cleanup.pending)}\n${status.remaining.nextCursor === null ? '' : `Next cursor: ${JSON.stringify(status.remaining.nextCursor)}\n`}`;
}
function write(
  writer: { write(text: string): unknown },
  text: string,
): boolean {
  try {
    // A false return from a Node stream means backpressure, not rejection.
    writer.write(text);
    return true;
  } catch {
    return false;
  }
}
function printResult(
  result: ToolResultEnvelopeShape,
  options: DrainCliOptions,
  json: boolean,
): boolean {
  if (json) {
    return write(options.stdout, `${JSON.stringify(result)}\n`);
  }
  const status = selectedStatus(result);
  let text = '';
  if (!result.ok)
    text += `${result.error!.code}: ${result.error!.message}\nCertainty: ${result.error!.certainty ?? 'not reported'}\n`;
  if (status !== null) text += statusText(status);
  else if (result.ok) text += `${JSON.stringify(result.result)}\n`;
  else if (result.status !== undefined)
    text += `Retained status: ${JSON.stringify(result.status)}\n`;
  return write(options.stdout, text);
}
function localFailure(
  options: DrainCliOptions,
  json: boolean,
  code: string,
  message: string,
  certainty: 'proved' | 'uncertain',
  recovery: Recovery = {},
): void {
  const args = recoveryArgs(recovery);
  if (json)
    write(
      options.stdout,
      `${JSON.stringify({ ok: false, error: { code, phase: 'drain', message, retryable: false, certainty }, ...(args === null ? {} : { recovery: { ...recovery, args } }) })}\n`,
    );
  else write(options.stderr, `${code}: ${message}\nCertainty: ${certainty}\n`);
  if (args !== null)
    write(
      options.stderr,
      `Recovery arguments after drain: ${JSON.stringify(args)}\n`,
    );
}

/** Retains only the failed transport's cleanup, never its discovery/command. */
async function settleTransportCleanup(retryCleanup: () => Promise<void>) {
  // A FileHandle or held promise alone does not keep the CLI process alive.
  // Keep this owner reachable even while its one cleanup attempt is held.
  const keepAlive = setInterval(() => undefined, 1000);
  try {
    for (;;) {
      try {
        await retryCleanup();
        return;
      } catch {
        await new Promise<void>((resolve) => setTimeout(resolve, 1000));
      }
    }
  } finally {
    clearInterval(keepAlive);
  }
}

/** Attaches once to the existing broker; never starts one or replays a request. */
export async function runDrainCli(
  args: readonly string[],
  options: DrainCliOptions,
): Promise<number> {
  let parsed: Parsed | null;
  try {
    parsed = parse([...args], options.stateDirectory);
  } catch {
    localFailure(
      options,
      args.includes('--json'),
      'ARGUMENT_INVALID',
      'Invalid drain arguments. Use drain --help for syntax.',
      'proved',
    );
    return 2;
  }
  if (parsed === null) {
    return write(options.stdout, USAGE) ? 0 : 1;
  }
  const client: DrainCliClient = options.client ?? {
    readEndpoint: readDrainControlEndpoint,
    call: callDrainControlEndpoint,
  };
  let attempted = false;
  let recovery: Recovery = {
    ...(typeof parsed.params['requestId'] === 'string'
      ? { requestId: parsed.params['requestId'] }
      : {}),
    ...(typeof parsed.params['drainId'] === 'string'
      ? { drainId: parsed.params['drainId'] }
      : {}),
  };
  try {
    const endpoint = await client.readEndpoint(parsed.directory);
    let id = 1;
    if (
      parsed.command === 'begin' &&
      parsed.params['requestId'] === undefined
    ) {
      attempted = true;
      const capabilities = envelope(
        await client.call(
          endpoint,
          { id: id++, method: 'capabilities', params: {} },
          { timeoutMs: parsed.timeoutMs },
        ),
      );
      if (!capabilities.ok) {
        printResult(capabilities, options, parsed.json);
        return 1;
      }
      const value = capabilities.result;
      if (
        !isPlainObject(value) ||
        !isExactU64(value['retryTimestamp']) ||
        value['brokerInstance'] !== endpoint.brokerInstance ||
        value['installationId'] !== endpoint.installationId
      )
        throw new ReplyError('Broker retry identity is invalid.');
      const requestId = `r1.${value['retryTimestamp']}.${randomBytes(16).toString('hex')}`;
      parsed.params['requestId'] = requestId;
      recovery = { requestId };
    }
    if (
      parsed.command === 'begin' &&
      !write(options.stderr, `Request ID: ${parsed.params['requestId']}\n`)
    ) {
      localFailure(
        options,
        parsed.json,
        'INTERNAL',
        'The recovery identity could not be written; begin was not sent.',
        'proved',
        recovery,
      );
      return 1;
    }
    const request: Request = {
      id,
      method:
        parsed.command === 'lookup' ? 'io_lookup' : `drain_${parsed.command}`,
      params: parsed.params,
    };
    attempted = true;
    const result = envelope(
      await client.call(endpoint, request, { timeoutMs: parsed.timeoutMs }),
    );
    const status = selectedStatus(result);
    if (result.ok && parsed.command !== 'lookup' && status === null)
      throw new ReplyError('Broker returned no drain status.');
    if (result.ok && parsed.command === 'lookup') {
      const value = result.result;
      if (
        !isPlainObject(value) ||
        !(
          (value['lookupKind'] === 'drain' &&
            status?.requestId === parsed.params['requestId']) ||
          (value['lookupKind'] === 'unknown-or-expired' &&
            value['requestId'] === parsed.params['requestId'])
        )
      )
        throw new ReplyError('Broker returned no matching lookup result.');
    }
    if (status !== null)
      recovery = { requestId: status.requestId, drainId: status.drainId };
    const rendered = printResult(result, options, parsed.json);
    if (!result.ok || !rendered) {
      const next = recoveryArgs(recovery);
      if (next !== null)
        write(
          options.stderr,
          `Recovery arguments after drain: ${JSON.stringify(next)}\n`,
        );
    }
    return result.ok && rendered ? 0 : 1;
  } catch (cause) {
    const certainty =
      isPlainObject(cause) &&
      (cause['certainty'] === 'proved' || cause['certainty'] === 'uncertain')
        ? cause['certainty']
        : attempted
          ? 'uncertain'
          : 'proved';
    const denied =
      isPlainObject(cause) &&
      (cause['code'] === 'EACCES' || cause['code'] === 'EPERM');
    localFailure(
      options,
      parsed.json,
      cause instanceof ReplyError
        ? 'PROTOCOL_VIOLATION'
        : denied
          ? 'FILE_PERMISSION'
          : 'BACKEND_UNAVAILABLE',
      cause instanceof ReplyError
        ? 'The broker reply could not be interpreted. Recover using the original identity.'
        : certainty === 'uncertain'
          ? 'The reply was lost; the command may have executed. Recover using the original identity.'
          : denied
            ? 'The local broker endpoint could not be accessed.'
            : 'The existing broker control endpoint is unavailable.',
      certainty,
      recovery,
    );
    if (
      cause instanceof DrainControlTransportError &&
      cause.retryCleanup !== undefined
    ) {
      write(
        options.stderr,
        'Waiting for local transport cleanup. The command will not be resent.\n',
      );
      await settleTransportCleanup(cause.retryCleanup);
    }
    return certainty === 'uncertain' ? 1 : denied ? 4 : 3;
  }
}
