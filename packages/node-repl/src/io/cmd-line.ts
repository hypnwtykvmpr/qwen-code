import { win32 } from 'node:path';
import type { OperationError } from './types.js';
import type { OperationResult } from './operations.js';
import { ARGV_MAX_ELEMENTS } from './operations.js';

/** cmd's parser has a smaller capacity than CreateProcessW. */
export const CMD_LINE_MAX_UNITS = 8_191;

function fail(
  code: OperationError['code'],
  message: string,
): OperationResult<never> {
  return {
    ok: false,
    error: {
      code,
      phase: 'admission',
      message,
      retryable: false,
      certainty: 'proved',
    },
  };
}

/**
 * Encode a batch parameter for cmd with extensions on and delayed expansion off.
 * Doubling quotes preserves the quoting state; backslashes are duplicated only
 * before a quote or the final delimiter for conventional batch forwarding.
 * The zero-length CD substring interrupts percent-variable expansion. This
 * strategy is also used by Rust's Windows batch argument implementation.
 */
function batchArgument(value: string): string {
  let encoded = value.replace(
    /(\\*)"/g,
    (_match, slashes: string) => slashes.repeat(2) + '""',
  );
  encoded = encoded.replace(/\\+$/, (slashes) => slashes.repeat(2));
  encoded = encoded.replace(/%/g, '%%cd:~,%');
  return '"' + encoded + '"';
}

/** Pure structured adapter; the public API never accepts a caller raw line. */
export function planCmdCommandLine(input: {
  program: string;
  target: string;
  args?: readonly string[];
}): OperationResult<{ commandLine: string }> {
  if (
    typeof input?.program !== 'string' ||
    !input.program ||
    typeof input.target !== 'string' ||
    !input.target ||
    (input.args !== undefined && !Array.isArray(input.args))
  )
    return fail(
      'ARGUMENT_INVALID',
      'A resolved cmd executable, batch target and argument array are required.',
    );
  const args = input.args ?? [];
  if (args.length > ARGV_MAX_ELEMENTS)
    return fail(
      'ARGUMENT_TOO_LONG',
      'The batch argument count exceeds the operation bound.',
    );
  for (const value of [input.program, input.target, ...args]) {
    if (typeof value !== 'string')
      return fail('ARGUMENT_INVALID', 'Batch arguments must be strings.');
    if (value.includes('\0'))
      return fail('ARGUMENT_NUL', 'A batch command component contains NUL.');
    if (/[\r\n]/.test(value))
      return fail(
        'ARGUMENT_INVALID',
        'Batch positional arguments cannot represent line breaks.',
      );
    if (value.length > CMD_LINE_MAX_UNITS)
      return fail(
        'ARGUMENT_TOO_LONG',
        'A batch command component exceeds cmd capacity.',
      );
  }
  if (
    !win32.isAbsolute(input.program) ||
    !win32.isAbsolute(input.target) ||
    input.program.includes('"') ||
    input.target.includes('"') ||
    !/\.(cmd|bat)$/i.test(input.target)
  )
    return fail(
      'ARGUMENT_INVALID',
      'The adapter requires absolute executable and .cmd or .bat paths.',
    );
  const commandLine =
    '"' +
    input.program +
    '" /d /e:on /v:off /s /c "' +
    [batchArgument(input.target), ...args.map(batchArgument)].join(' ') +
    '"';
  if (commandLine.length > CMD_LINE_MAX_UNITS)
    return fail(
      'ARGUMENT_TOO_LONG',
      'The encoded batch command exceeds cmd capacity.',
    );
  return { ok: true, value: { commandLine } };
}
