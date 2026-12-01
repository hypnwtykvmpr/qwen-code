#!/usr/bin/env node
/**
 * One-command source setup for the node-repl-io workspace.
 *
 * Idempotent: safe to run repeatedly. Checks prerequisites, runs the pinned
 * frozen install, builds the browser-use and cua-sdk TypeScript packages,
 * builds node-repl and provisions its native I/O bundle, then prints the
 * exact MCP client configuration for the managed I/O server.
 *
 * Never installs system tooling, never touches client settings, never
 * downloads anything outside the pinned lockfile install.
 */
import { execFileSync, spawnSync } from 'node:child_process';
import { existsSync, readFileSync, realpathSync } from 'node:fs';
import path from 'node:path';
import { fileURLToPath } from 'node:url';

const root = realpathSync(
  path.resolve(path.dirname(fileURLToPath(import.meta.url)), '..'),
);
const isWin = process.platform === 'win32';
const failures = [];

const step = (label) => console.log(`\n==> ${label}`);
const fail = (label, detail) => {
  failures.push(label);
  console.error(`FAIL  ${label}${detail ? `\n      ${detail}` : ''}`);
};
const run = (label, command, args, options = {}) => {
  const useShell = options.shell ?? false;
  const result = useShell
    ? spawnSync([command, ...args].join(' '), {
        cwd: options.cwd ?? root,
        stdio: 'inherit',
        shell: true,
        env: process.env,
      })
    : spawnSync(command, args, {
        cwd: options.cwd ?? root,
        stdio: 'inherit',
        env: process.env,
      });
  if (result.status !== 0) {
    fail(
      label,
      `${command} exited with ${result.status ?? result.error?.message}`,
    );
    if (options.report) {
      return false;
    }
    console.error(
      `\nsetup incomplete: ${label} failed. Fix the cause above and re-run; no configuration prints for a partial setup.`,
    );
    process.exit(1);
  }
  return true;
};

// 1. Prerequisites.
step('checking prerequisites');
const [major, minor] = process.version
  .slice(1)
  .split('.')
  .map((part) => Number(part));
// The pinned pnpm requires Node >=22.13; anything older fails inside the
// required package manager long after this check would have caught it.
if (major < 22 || (major === 22 && minor < 13)) {
  fail(
    'node version',
    `Node.js 22.13 or later is required; this is ${process.version}. Install a current Node 22.13 or later and re-run.`,
  );
} else {
  console.log(`node ${process.version} ok`);
}
const corepackProbe = spawnSync('corepack --version', {
  stdio: 'pipe',
  shell: true,
});
if (corepackProbe.status !== 0) {
  fail(
    'corepack',
    'corepack is missing. It ships with Node.js; if it is disabled, run `corepack enable` once with elevated rights and re-run this setup.',
  );
} else {
  console.log(`corepack ${String(corepackProbe.stdout).trim()} ok`);
}
const pinnedPm = JSON.parse(
  readFileSync(path.join(root, 'package.json'), 'utf8'),
).packageManager;
console.log(`package manager pinned: ${pinnedPm}`);

if (failures.length) {
  console.error(
    '\nprerequisites missing; fix the items above and re-run. Nothing was installed or changed.',
  );
  process.exit(1);
}

// 2. Pinned frozen install (idempotent; also runs cua-sdk postinstall provisioning).
step('installing pinned dependencies (frozen lockfile)');
if (
  !run('frozen install', 'corepack', ['pnpm', 'install', '--frozen-lockfile'], {
    shell: isWin,
    report: true,
  })
) {
  console.error(
    '\ninstall failed; the lockfile and manifests must agree. Re-run after correcting the reported package.',
  );
  process.exit(1);
}

// 3. Build the two SDK packages.
for (const [label, dir, buildArgs] of [
  ['browser-use', 'packages/browser-use', ['run', 'build']],
  ['cua-sdk', 'packages/cua-driver/typescript', ['run', 'build']],
]) {
  step(`building ${label}`);
  run(`build ${label}`, 'corepack', ['pnpm', ...buildArgs], {
    cwd: path.join(root, dir),
    shell: isWin,
  });
}

// 4. Build node-repl and provision the native I/O bundle in one pass.
//    build.mjs wipes dist on entry, so a reuse check after a plain build can
//    never trigger, and a plain build would delete a provisioned bundle.
//    Cargo's own cache makes repeat builds cheap; when cargo is missing, the
//    only honest reuse is an already-complete dist, which we then keep as-is.
const nrDir = path.join(root, 'packages', 'node-repl');
const platformKey = `${process.platform}-${process.arch}`;
const manifestPath = path.join(
  nrDir,
  'dist',
  'native',
  platformKey,
  'native-io.manifest.json',
);
const serverBuilt =
  existsSync(path.join(nrDir, 'dist', 'index.js')) &&
  existsSync(path.join(nrDir, 'dist', 'experimental.js'));
const cargoProbe = spawnSync('cargo --version', { stdio: 'pipe', shell: true });
if (cargoProbe.status === 0) {
  step('building node-repl with native I/O provisioning');
  console.log(`cargo ${String(cargoProbe.stdout).trim()} ok`);
  // The provisioning build runs cargo with --offline --locked, so the pinned
  // dependency set must already be in cargo's cache. cargo fetch with the
  // workspace lockfile is the one online step; running it inside native-io
  // makes rustup resolve the pinned toolchain from rust-toolchain.toml. The
  // build itself compiles for the host target only: no cross toolchain, no
  // system changes.
  const nativeRoot = path.join(nrDir, 'native-io');
  if (
    !run('cargo fetch (pinned lockfile)', 'cargo', ['fetch', '--locked'], {
      cwd: nativeRoot,
      shell: isWin,
      report: true,
    })
  ) {
    console.error(
      '\ncargo fetch failed; the native crate dependencies could not be downloaded. Check the network and re-run.',
    );
    process.exit(1);
  }
  run(
    'build node-repl with native bundle',
    process.execPath,
    ['build.mjs', '--native'],
    { cwd: nrDir },
  );
} else if (serverBuilt && existsSync(manifestPath)) {
  console.log(
    `cargo not found; keeping the built server and the provisioned ${platformKey} bundle as-is.`,
  );
  console.log(
    'install Rust through rustup (https://rustup.rs) and re-run if you change sources and need a rebuild.',
  );
} else {
  fail(
    'native provisioning',
    'no provisioned native bundle exists and cargo (Rust) is missing. Install Rust through rustup (https://rustup.rs) and re-run this setup.',
  );
  console.error(
    '\nsetup incomplete: native provisioning failed. Fix the cause above and re-run; no configuration prints for a partial setup.',
  );
  process.exit(1);
}

// On the two development-only targets the loader admits the bundle only from
// the explicit development root, so the smoke and the printed configuration
// must both carry that declaration with the exact same value. Everywhere else
// the variable stays absent and installed-target behavior is unchanged.
const devOnlyTargets = new Set(['darwin-x64', 'linux-arm64']);
let devRootEnv = {};
if (devOnlyTargets.has(platformKey)) {
  const nativeDist = path.join(nrDir, 'dist', 'native');
  let canonical;
  try {
    canonical = realpathSync(nativeDist);
  } catch {
    canonical = path.resolve(nativeDist);
  }
  devRootEnv = { NATIVE_IO_DEVELOPMENT_ROOT: canonical };
  process.env['NATIVE_IO_DEVELOPMENT_ROOT'] = canonical;
  console.log(
    `development-only target ${platformKey}: the managed server and its configuration carry NATIVE_IO_DEVELOPMENT_ROOT=${canonical}`,
  );
}

// 5. Verify both server handshakes with the shipped smokes, including the
//    managed I/O server the printed configuration points at.
step('verifying the MCP handshakes');
run('mcp smoke', process.execPath, ['scripts/mcp-smoke.mjs'], { cwd: nrDir });
run('managed io smoke', process.execPath, ['scripts/mcp-smoke-managed.mjs'], {
  cwd: nrDir,
});

// 6. Print the exact MCP configuration.
const experimentalEntry = realpathSync(
  path.join(nrDir, 'dist', 'experimental.js'),
);
const standardEntry = realpathSync(path.join(nrDir, 'dist', 'index.js'));
const config = {
  mcpServers: {
    'node-repl': {
      command: process.execPath,
      args: [experimentalEntry],
      cwd: root,
      env: {
        NODE_REPL_IO_BYTE_PATH: 'rust',
        ...devRootEnv,
      },
    },
  },
};
if (failures.length) {
  console.error(
    `\nsetup incomplete: ${failures.join(', ')}. Fix the items above and re-run; no configuration prints for a partial setup.`,
  );
  process.exit(1);
}

console.log('\n==> MCP configuration for the managed I/O server');
console.log(
  'paste this object into your client settings (the file is yours; this setup never modifies it):\n',
);
console.log(JSON.stringify(config, null, 2));
console.log(
  `\nthe standard persistent-JavaScript server is at:\n  ${standardEntry}\nuse the same shape with that path in args if you want it instead.`,
);
console.log('\nsetup complete.');
