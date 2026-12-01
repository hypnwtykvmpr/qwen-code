import { describe, expect, it } from 'vitest';
import { win32 } from 'node:path';
import { CMD_LINE_MAX_UNITS, planCmdCommandLine } from './cmd-line.js';

const base = win32.resolve(process.cwd());
const program = win32.join(base, 'cmd.exe');
const target = win32.join(base, 'fixture with spaces.cmd');

describe('structured batch command planning', () => {
  it('preserves empty arguments, literal percent syntax and quote boundaries in one raw line', () => {
    const result = planCmdCommandLine({
      program,
      target,
      args: ['', '%PATH%', 'a"b', 'tail\\', '& | ! ^'],
    });
    if (!result.ok) throw result.error;
    expect(result.value.commandLine).toContain(
      '"' + program + '" /d /e:on /v:off /s /c ""',
    );
    expect(result.value.commandLine).toContain(
      ' "" "%%cd:~,%PATH%%cd:~,%" "a""b" "tail\\\\" "& | ! ^"',
    );
    expect(result.value.commandLine.endsWith('""')).toBe(true);
  });
  it('bounds the encoded representation and distinguishes malformed arguments from NUL', () => {
    expect(
      planCmdCommandLine({
        program,
        target,
        args: ['%'.repeat(CMD_LINE_MAX_UNITS / 2)],
      }),
    ).toMatchObject({ ok: false, error: { code: 'ARGUMENT_TOO_LONG' } });
    expect(planCmdCommandLine({ program, target, args: ['\0'] })).toMatchObject(
      { ok: false, error: { code: 'ARGUMENT_NUL' } },
    );
    expect(
      planCmdCommandLine({ program, target, args: ['a\nb'] }),
    ).toMatchObject({ ok: false, error: { code: 'ARGUMENT_INVALID' } });
    expect(
      planCmdCommandLine({ program, target: 'relative.cmd' }),
    ).toMatchObject({ ok: false, error: { code: 'ARGUMENT_INVALID' } });
  });
});
