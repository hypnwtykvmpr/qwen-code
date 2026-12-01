/**
 * @license
 * SPDX-License-Identifier: Apache-2.0
 */

/**
 * OS floor check: is this host at or above the declared minimum for its own
 * platform? The floor comes from one declared file (`native-io/os-floor.json`)
 * so the number cannot drift between the check, the capability text and the
 * evidence.
 *
 * The Windows build is read from `os.release()`. macOS is read from the Darwin
 * kernel major, which maps to the macOS major as Darwin - 9 from macOS 11 on
 * (Darwin 20 -> macOS 11, 22 -> 13, 24 -> 15). Nothing here queries a
 * management API: no WMI/CIM, no shell out.
 *
 * Only the host platform is evaluated: a floor for a different platform is
 * reported, never guessed from this host's release.
 *
 * Exit codes: 0 at or above the floor, 3 below it, 2 the platform is not
 * evaluated here (reported as `platform-unavailable`, which is not a pass),
 * 4 the floor file is missing or malformed.
 */

import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { fileURLToPath } from 'node:url';

const PACKAGE_ROOT = path.resolve(
  path.dirname(fileURLToPath(import.meta.url)),
  '..',
);
const FLOOR_PATH = path.join(PACKAGE_ROOT, 'native-io', 'os-floor.json');

function parseArguments(argv) {
  const options = { floor: null, jsonPath: null, quiet: false, platform: null };
  for (let index = 0; index < argv.length; index += 1) {
    const argument = argv[index];
    if (argument === '--floor' && argv[index + 1] !== undefined) {
      const value = Number(argv[index + 1]);
      if (!Number.isSafeInteger(value) || value <= 0) {
        throw new Error(
          '--floor must be a positive integer build or version number',
        );
      }
      options.floor = value;
      index += 1;
    } else if (argument === '--json' && argv[index + 1] !== undefined) {
      options.jsonPath = argv[index + 1];
      index += 1;
    } else if (argument === '--platform' && argv[index + 1] !== undefined) {
      const value = argv[index + 1];
      if (!['win32', 'linux', 'darwin'].includes(value)) {
        throw new Error('--platform must be win32, linux or darwin');
      }
      options.platform = value;
      index += 1;
    } else if (argument === '--quiet') {
      options.quiet = true;
    } else {
      throw new Error(`unknown argument: ${argument}`);
    }
  }
  return options;
}

function readFloor() {
  if (!fs.existsSync(FLOOR_PATH)) {
    throw new Error(`floor file is missing: ${FLOOR_PATH}`);
  }
  const parsed = JSON.parse(fs.readFileSync(FLOOR_PATH, 'utf8'));
  if (
    parsed === null ||
    typeof parsed !== 'object' ||
    Number.isNaN(parsed.schemaVersion)
  ) {
    throw new Error('floor file is malformed');
  }
  return parsed;
}

function windowsBuild(release) {
  const parts = release.split('.');
  if (parts.length < 3) return null;
  const build = Number(parts[2]);
  return Number.isSafeInteger(build) ? build : null;
}

/** The macOS major for a Darwin kernel release, or null below macOS 11. */
function macosMajor(release) {
  const darwin = Number(release.split('.')[0]);
  if (!Number.isSafeInteger(darwin) || darwin < 20) return null;
  return darwin - 9;
}

/** A declared `major[.minor]` floor as its major number. */
function declaredMajor(version) {
  if (typeof version !== 'string') return null;
  const major = Number(version.split('.')[0]);
  return Number.isSafeInteger(major) && major > 0 ? major : null;
}

function evaluate(options) {
  const floor = readFloor();
  const platform = options.platform ?? process.platform;
  const evidence = {
    platform,
    arch: process.arch,
    release: os.release(),
    version: os.version(),
    nodeVersion: process.version,
    floorFile: path
      .relative(PACKAGE_ROOT, FLOOR_PATH)
      .split(path.sep)
      .join('/'),
  };
  if (platform !== process.platform) {
    return {
      report: {
        schemaVersion: 1,
        generatedAt: new Date().toISOString(),
        evidence,
        required: null,
        actual: null,
        verdict: 'platform-unavailable',
        detail: `this check evaluates the host platform only; ${platform} is evaluated on its own host`,
      },
      exitCode: 2,
    };
  }
  const declared =
    platform === 'win32'
      ? {
          actual: windowsBuild(os.release()),
          required: floor.windows?.minimumBuild ?? null,
          basis: 'Windows build',
        }
      : platform === 'darwin'
        ? {
            actual: macosMajor(os.release()),
            required: declaredMajor(floor.macos?.minimumVersion),
            basis: 'macOS major version',
          }
        : null;
  if (declared === null) {
    return {
      report: {
        schemaVersion: 1,
        generatedAt: new Date().toISOString(),
        evidence,
        required: null,
        actual: null,
        verdict: 'platform-unavailable',
        detail: `this check has no ${platform} floor; it evaluates Windows and macOS on their own hosts`,
      },
      exitCode: 2,
    };
  }
  const actual = declared.actual;
  const required = options.floor ?? declared.required;
  if (actual === null || required === null) {
    return {
      report: {
        schemaVersion: 1,
        generatedAt: new Date().toISOString(),
        evidence,
        required,
        actual,
        verdict: 'undeterminable',
        detail: `the ${declared.basis} could not be read from the declared floor or the host release`,
      },
      exitCode: 4,
    };
  }
  const atOrAbove = actual >= required;
  return {
    report: {
      schemaVersion: 1,
      generatedAt: new Date().toISOString(),
      evidence,
      required,
      actual,
      verdict: atOrAbove ? 'supported' : 'below-floor',
      detail: atOrAbove
        ? `${actual} is at or above the declared ${declared.basis} floor ${required}`
        : `${actual} is below the declared ${declared.basis} floor ${required}`,
    },
    exitCode: atOrAbove ? 0 : 3,
  };
}

function main() {
  const options = parseArguments(process.argv.slice(2));
  const { report, exitCode } = evaluate(options);
  if (options.jsonPath !== null) {
    fs.mkdirSync(path.dirname(path.resolve(options.jsonPath)), {
      recursive: true,
    });
    fs.writeFileSync(
      path.resolve(options.jsonPath),
      `${JSON.stringify(report, null, 2)}\n`,
      'utf8',
    );
  }
  if (!options.quiet) {
    process.stdout.write(
      `os floor: platform=${report.evidence.platform} actual=${String(report.actual)} required=${String(report.required)} verdict=${report.verdict} (${report.detail})\n`,
    );
  }
  return exitCode;
}

process.exitCode = main();
