/**
 * Cross-route agreement for the one pipe-name grammar. The battery is the
 * worker's own documented case set from validate_user_pipe_name in
 * ownership-core: every route must accept and refuse exactly what the native
 * validator does, so a name admitted by one boundary is never refused by
 * another. referencePipeNames exercises the reference route end to end; the
 * tee route is wired to the same module and shares these outcomes by
 * construction.
 */
import { describe, expect, it } from 'vitest';

import { referencePipeNames } from './node-reference-bytes.js';
import { pipeNameWithinBounds, validPipeTail } from './pipe-name-grammar.js';

const PREFIX = '\\\\.\\pipe\\';
const named = (tail: string) => `${PREFIX}${tail}`;

/** Cases mirrored from the native validator's documented rules and tests. */
const CASES: ReadonlyArray<readonly [string, boolean]> = [
  ['node-repl-user-a', true],
  ['a b.c-d', true],
  ['.', false],
  ['..', false],
  ['a..b', false],
  ['a/b', false],
  ['a\\b', false],
  ['', false],
];

describe('the shared pipe-name grammar', () => {
  for (const [tail, expected] of CASES) {
    it(`${expected ? 'accepts' : 'refuses'} the tail ${JSON.stringify(tail)}`, () => {
      expect(validPipeTail(tail)).toBe(expected);
    });
  }

  it('bounds the whole name at 256 UTF-16 units', () => {
    const longest = named('a'.repeat(256 - PREFIX.length));
    expect(pipeNameWithinBounds(longest, PREFIX.length)).toBe(true);
    expect(pipeNameWithinBounds(`${longest}a`, PREFIX.length)).toBe(false);
  });

  it('refuses an embedded NUL', () => {
    expect(pipeNameWithinBounds(named('a\0b'), PREFIX.length)).toBe(false);
  });

  it('refuses a bare prefix', () => {
    expect(pipeNameWithinBounds(PREFIX, PREFIX.length)).toBe(false);
  });
});

describe('cross-route agreement', () => {
  const referenceAccepts = (tail: string): boolean => {
    try {
      referencePipeNames(
        {
          transport: 'named-pipe',
          stdin: named(tail),
          stdout: named('stdout-ok'),
          stderr: named('stderr-ok'),
        },
        true,
      );
      return true;
    } catch {
      return false;
    }
  };

  for (const [tail, expected] of CASES) {
    it(`the reference route agrees on ${JSON.stringify(tail)}`, () => {
      expect(referenceAccepts(tail)).toBe(expected);
      expect(referenceAccepts(tail)).toBe(validPipeTail(tail));
    });
  }

  it('the reference route bounds names exactly like the grammar', () => {
    const longest = 'a'.repeat(256 - PREFIX.length);
    expect(referenceAccepts(longest)).toBe(true);
    expect(referenceAccepts(`${longest}a`)).toBe(false);
    expect(referenceAccepts('a\0b')).toBe(false);
  });
});
