/**
 * @license
 * SPDX-License-Identifier: Apache-2.0
 */

/**
 * Install/rollback registration producer for the experimental server.
 *
 * The acceptance clause is about *what the install writes into a registration*
 * and what a rollback restores, not about touching a live client configuration.
 * This producer therefore works on a config copy and refuses anything else: the
 * `--config` path must resolve inside `--scratch`, or it exits with
 * REGISTRATION_OUTSIDE_SCRATCH before it reads a byte. It never edits an
 * installed runtime, a global config or a live MCP registration.
 *
 * Usage:
 *   node scripts/registration-report.mjs --config <file> --scratch <dir> [--json <path>]
 *   node scripts/registration-report.mjs --config <file> --scratch <dir> --rollback
 *
 * Exit codes: 0 done, 2 refused (outside scratch / malformed config), 4 missing
 * input.
 */

import fs from 'node:fs';
import path from 'node:path';

const SERVER_NAME = 'node-repl';
/** Prior client-visible names this producer retires when writing `node-repl`. */
const RETIRED_ALIASES = Object.freeze([
  'node-repl-io',
  'node-repl-io-experimental',
]);

function parseArguments(argv) {
  const options = {
    config: null,
    scratch: null,
    jsonPath: null,
    rollback: false,
  };
  for (let index = 0; index < argv.length; index += 1) {
    const argument = argv[index];
    const next = argv[index + 1];
    if (argument === '--config' && next !== undefined) {
      options.config = next;
      index += 1;
    } else if (argument === '--scratch' && next !== undefined) {
      options.scratch = next;
      index += 1;
    } else if (argument === '--json' && next !== undefined) {
      options.jsonPath = next;
      index += 1;
    } else if (argument === '--rollback') {
      options.rollback = true;
    } else {
      throw new Error(`unknown argument: ${argument}`);
    }
  }
  if (options.config === null || options.scratch === null) {
    throw new Error('--config and --scratch are required');
  }
  return options;
}

function insideScratch(configPath, scratchPath) {
  const scratch = fs.realpathSync(path.resolve(scratchPath));
  const parent = fs.realpathSync(path.dirname(path.resolve(configPath)));
  const relative = path.relative(scratch, parent);
  return (
    relative === '' ||
    (!relative.startsWith('..') && !path.isAbsolute(relative))
  );
}

function registrationNames(config) {
  const servers = config?.mcpServers;
  if (
    servers === null ||
    typeof servers !== 'object' ||
    Array.isArray(servers)
  ) {
    throw new Error('config has no mcpServers object');
  }
  return Object.keys(servers).sort();
}

function main() {
  const options = parseArguments(process.argv.slice(2));
  const configPath = path.resolve(options.config);
  const snapshotPath = `${configPath}.before`;

  if (!fs.existsSync(configPath)) {
    process.stderr.write(`registration: missing config ${configPath}\n`);
    return 4;
  }
  if (!insideScratch(configPath, options.scratch)) {
    process.stderr.write(
      'registration: REGISTRATION_OUTSIDE_SCRATCH the config must live inside --scratch; no live registration is ever touched\n',
    );
    return 2;
  }

  const original = fs.readFileSync(configPath, 'utf8');
  let config;
  try {
    config = JSON.parse(original);
  } catch {
    process.stderr.write('registration: config is not valid JSON\n');
    return 2;
  }

  let report;
  if (options.rollback) {
    if (!fs.existsSync(snapshotPath)) {
      process.stderr.write('registration: no rollback snapshot to restore\n');
      return 4;
    }
    const before = fs.readFileSync(snapshotPath, 'utf8');
    fs.writeFileSync(configPath, before, 'utf8');
    fs.rmSync(snapshotPath, { force: true });
    const restored = fs.readFileSync(configPath, 'utf8');
    report = {
      schemaVersion: 1,
      operation: 'rollback',
      config: configPath,
      restoredNames: registrationNames(JSON.parse(restored)),
      byteIdenticalToSnapshot: restored === before,
    };
  } else {
    const beforeNames = registrationNames(config);
    // Keep the first pending snapshot. A second register must not overwrite it,
    // so rollback always restores the original pre-registration config.
    if (!fs.existsSync(snapshotPath)) {
      fs.writeFileSync(snapshotPath, original, 'utf8');
    }
    const removedAliases = [];
    for (const alias of RETIRED_ALIASES) {
      if (Object.prototype.hasOwnProperty.call(config.mcpServers, alias)) {
        delete config.mcpServers[alias];
        removedAliases.push(alias);
      }
    }
    removedAliases.sort();
    // Register under node-repl, replacing any existing node-repl entry. Never
    // add a sibling name.
    config.mcpServers[SERVER_NAME] = {
      command: 'node',
      args: ['<experimental-server-entry>'],
      env: { NODE_REPL_IO_EXPERIMENTAL: '1' },
    };
    fs.writeFileSync(
      configPath,
      `${JSON.stringify(config, null, 2)}\n`,
      'utf8',
    );
    const after = JSON.parse(fs.readFileSync(configPath, 'utf8'));
    const originalServers = JSON.parse(original).mcpServers;
    const ignoredForPrior = new Set([SERVER_NAME, ...RETIRED_ALIASES]);
    report = {
      schemaVersion: 1,
      operation: 'register',
      config: configPath,
      beforeNames,
      afterNames: registrationNames(after),
      registeredName: SERVER_NAME,
      removedAliases,
      priorEntriesUntouched: beforeNames
        .filter((name) => !ignoredForPrior.has(name))
        .every(
          (name) =>
            JSON.stringify(after.mcpServers[name]) ===
            JSON.stringify(originalServers[name]),
        ),
    };
  }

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
  process.stdout.write(`registration: ${JSON.stringify(report)}\n`);
  return 0;
}

process.exitCode = main();
