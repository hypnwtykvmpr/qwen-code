/**
 * The one pipe-name grammar every pipe boundary shares. Mirrors the worker's
 * native validator exactly: the rules below are the same rules
 * `validate_user_pipe_name` applies in ownership-core, so a name one route
 * accepts is a name every route accepts. Prefix spellings stay per-route â€”
 * the grammar here decides the tail and the bounds, not which local prefix a
 * route chooses to write.
 */

/** Microsoft documents the entire pipe name string as at most 256 UTF-16 units. */
export const PIPE_NAME_MAX_UNITS = 256;

/**
 * The tail must stay inside the pipe namespace: no separator of either
 * folding â€” the object manager can fold a forward slash even where the pipe
 * API does not document one â€” and no dot material at all, because a dot
 * segment is traversal material the moment any separator form survives. A
 * lone `.` is refused exactly like `..` and any `..` substring.
 */
export function validPipeTail(tail: string): boolean {
  if (tail.length === 0) return false;
  if (tail.includes('\\') || tail.includes('/')) return false;
  if (tail === '.' || tail.includes('..')) return false;
  return true;
}

/**
 * The whole-name bounds the native validator applies: at most 256 UTF-16
 * units (a JavaScript string's length is its UTF-16 unit count), strictly
 * more than the prefix alone, and never an embedded NUL.
 */
export function pipeNameWithinBounds(
  fullName: string,
  prefixUnits: number,
): boolean {
  if (fullName.length > PIPE_NAME_MAX_UNITS) return false;
  if (fullName.length <= prefixUnits) return false;
  return !fullName.includes('\0');
}
