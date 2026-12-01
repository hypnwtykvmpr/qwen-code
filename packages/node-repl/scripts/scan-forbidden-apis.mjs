/**
 * @license
 * SPDX-License-Identifier: Apache-2.0
 */

/**
 * Forbidden-API scan: no WMI/CIM anywhere in the product, its launchers,
 * discovery, diagnostics, benchmarks, cleanup paths, tests or Rust crates.
 *
 * The signatures are *invocations and class names*, not the letters "wmi": a
 * naive `Win32_` substring match hits ordinary identifiers such as
 * `win32_code`, so every signature below names a specific API, class or shell
 * cmdlet. Each signature literal is assembled from fragments so this file does
 * not match itself.
 *
 * Exit codes: 0 clean, 1 forbidden API found, 3 a declared root is missing.
 */

import fs from 'node:fs';
import path from 'node:path';
import { fileURLToPath } from 'node:url';

const PACKAGE_ROOT = path.resolve(
  path.dirname(fileURLToPath(import.meta.url)),
  '..',
);

const SIGNATURES = [
  {
    name: 'wmi-class',
    pattern: new RegExp(
      '\\bWin32_(Pro' +
        'cess|Operating' +
        'System|Comp' +
        'uterSystem|Logi' +
        'calDisk)\\b',
    ),
  },
  { name: 'wmi-cmdlet', pattern: new RegExp('\\bGet-Wmi' + 'Object\\b', 'i') },
  { name: 'wmi-alias', pattern: new RegExp('\\bg' + 'wmi\\b', 'i') },
  {
    name: 'cim-cmdlet',
    pattern: new RegExp('\\bGet-Cim' + 'Instance\\b', 'i'),
  },
  { name: 'cim-alias', pattern: new RegExp('\\bg' + 'cim\\b', 'i') },
  {
    name: 'wmi-cli',
    pattern: new RegExp('(^|[\\\\/\\s"\'])w' + 'mic(\\s|$)', 'im'),
  },
  {
    name: 'wmi-com-interface',
    pattern: new RegExp('\\bIWbem' + '(Locator|Services|ClassObject)\\b'),
  },
  { name: 'wmi-namespace', pattern: new RegExp('root[\\\\/]+ci' + 'mv2', 'i') },
  {
    name: 'dotnet-management',
    pattern: new RegExp(
      '\\bSystem\\.Management\\.(Management' + 'Object|Management' + 'Scope)',
    ),
  },
  {
    name: 'wbem-scripting',
    pattern: new RegExp('\\bWbem' + 'Scripting\\.', 'i'),
  },
];

const DEFAULT_ROOTS = ['src', 'scripts', 'native-io/crates', 'tests'];

const SKIP_DIRECTORIES = new Set([
  'node_modules',
  'dist',
  'target',
  '.git',
  'artifacts',
]);

const TEXT_EXTENSIONS = new Set([
  '.ts',
  '.mts',
  '.cts',
  '.js',
  '.mjs',
  '.cjs',
  '.rs',
  '.ps1',
  '.psm1',
  '.cmd',
  '.bat',
  '.sh',
  '.toml',
  '.json',
]);

function parseArguments(argv) {
  const options = { roots: DEFAULT_ROOTS, jsonPath: null, quiet: false };
  for (let index = 0; index < argv.length; index += 1) {
    const argument = argv[index];
    if (argument === '--roots' && argv[index + 1] !== undefined) {
      options.roots = argv[index + 1]
        .split(',')
        .map((entry) => entry.trim())
        .filter((entry) => entry.length > 0);
      index += 1;
    } else if (argument === '--json' && argv[index + 1] !== undefined) {
      options.jsonPath = argv[index + 1];
      index += 1;
    } else if (argument === '--quiet') {
      options.quiet = true;
    } else {
      throw new Error(`unknown argument: ${argument}`);
    }
  }
  return options;
}

function collectFiles(root) {
  const files = [];
  const stack = [root];
  while (stack.length > 0) {
    const current = stack.pop();
    const entries = fs.readdirSync(current, { withFileTypes: true });
    for (const entry of entries) {
      if (entry.isDirectory()) {
        if (SKIP_DIRECTORIES.has(entry.name)) continue;
        stack.push(path.join(current, entry.name));
        continue;
      }
      if (!entry.isFile()) continue;
      if (!TEXT_EXTENSIONS.has(path.extname(entry.name))) continue;
      files.push(path.join(current, entry.name));
    }
  }
  return files.sort();
}

function scanFile(file, repositoryRoot) {
  const hits = [];
  const text = fs.readFileSync(file, 'utf8');
  const lines = text.split('\n');
  for (let lineIndex = 0; lineIndex < lines.length; lineIndex += 1) {
    const line = lines[lineIndex];
    for (const signature of SIGNATURES) {
      const match = signature.pattern.exec(line);
      if (match === null) continue;
      hits.push({
        file: path.relative(repositoryRoot, file).split(path.sep).join('/'),
        line: lineIndex + 1,
        column: match.index + 1,
        signature: signature.name,
        text: line.trim().slice(0, 200),
      });
    }
  }
  return hits;
}

function main() {
  const options = parseArguments(process.argv.slice(2));
  const repositoryRoot = path.resolve(PACKAGE_ROOT, '..', '..');
  const missingRoots = [];
  const scannedFiles = [];
  const hits = [];
  for (const relativeRoot of options.roots) {
    const absoluteRoot = path.resolve(PACKAGE_ROOT, relativeRoot);
    if (!fs.existsSync(absoluteRoot)) {
      missingRoots.push(relativeRoot);
      continue;
    }
    const stat = fs.statSync(absoluteRoot);
    const files = stat.isDirectory()
      ? collectFiles(absoluteRoot)
      : [absoluteRoot];
    for (const file of files) {
      scannedFiles.push(
        path.relative(repositoryRoot, file).split(path.sep).join('/'),
      );
      hits.push(...scanFile(file, repositoryRoot));
    }
  }
  const report = {
    schemaVersion: 1,
    generatedAt: new Date().toISOString(),
    roots: options.roots,
    missingRoots,
    scannedFiles: scannedFiles.length,
    signatures: SIGNATURES.map((signature) => signature.name),
    hits,
  };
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
      `forbidden-api scan: ${report.scannedFiles} files, ${hits.length} hits, ${missingRoots.length} missing roots${
        missingRoots.length === 0 ? '' : ` (${missingRoots.join(', ')})`
      }\n`,
    );
    for (const hit of hits) {
      process.stdout.write(
        `  ${hit.file}:${hit.line}:${hit.column} ${hit.signature} ${hit.text}\n`,
      );
    }
  }
  if (hits.length > 0) return 1;
  if (missingRoots.length > 0) return 3;
  return 0;
}

process.exitCode = main();
