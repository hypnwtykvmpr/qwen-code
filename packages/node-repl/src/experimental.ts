#!/usr/bin/env node
import { realpathSync } from 'node:fs';
import fs from 'node:fs/promises';
import os from 'node:os';
import path from 'node:path';
import { pathToFileURL } from 'node:url';
import { StdioServerTransport } from '@modelcontextprotocol/sdk/server/stdio.js';
import {
  createExperimentalNodeReplMcpServer,
  ExperimentalStartupFailure,
} from './experimental-server.js';
import { resolveContextFromEnv } from './mcp-server.js';

export { createExperimentalNodeReplMcpServer } from './experimental-server.js';

export function resolveExperimentalBytePath(
  env: NodeJS.ProcessEnv = process.env,
): 'rust' | 'node-reference' {
  const selected = env['NODE_REPL_IO_BYTE_PATH'] ?? 'rust';
  if (selected !== 'rust' && selected !== 'node-reference')
    throw new Error('NODE_REPL_IO_BYTE_PATH must be rust or node-reference.');
  return selected;
}

export function resolveExperimentalStateDirectory(
  env: NodeJS.ProcessEnv = process.env,
  homeDir = os.homedir(),
  platform: NodeJS.Platform = process.platform,
): string {
  if (env['NODE_REPL_IO_STATE_DIR'])
    return path.resolve(env['NODE_REPL_IO_STATE_DIR']);
  const base =
    platform === 'win32'
      ? env['LOCALAPPDATA'] || path.join(homeDir, 'AppData', 'Local')
      : platform === 'darwin'
        ? path.join(homeDir, 'Library', 'Application Support')
        : env['XDG_STATE_HOME'] || path.join(homeDir, '.local', 'state');
  return path.join(base, 'node-repl-io');
}

export async function probeExperimentalStateFilesystem(
  stateDirectory: string,
  create: boolean,
): Promise<void> {
  const probe = await import('./io/file-identity-probe.js');
  if (create) {
    await fs.mkdir(stateDirectory, { recursive: true });
    await probe.assertConsistentFileIdentity({ directory: stateDirectory });
    return;
  }

  let stateExists = false;
  try {
    stateExists = (await fs.stat(stateDirectory)).isDirectory();
  } catch (error) {
    if ((error as NodeJS.ErrnoException).code !== 'ENOENT') throw error;
  }
  if (!stateExists) {
    await probe.assertConsistentFileIdentity({ directory: os.tmpdir() });
    return;
  }

  const installationId = path.join(stateDirectory, 'installation-id');
  try {
    if ((await fs.lstat(installationId)).isFile()) {
      await probe.assertExistingFileIdentity({ file: installationId });
      return;
    }
  } catch (error) {
    if ((error as NodeJS.ErrnoException).code !== 'ENOENT') throw error;
  }
  // Without the stable installation identity there is no state file whose
  // identity can be compared. Nothing may be written in a read-only mode.
  await probe.assertConsistentFileIdentity({ directory: os.tmpdir() });
}

export async function runExperimentalServer(): Promise<void> {
  const stateDirectory = resolveExperimentalStateDirectory();
  await probeExperimentalStateFilesystem(stateDirectory, true);
  const ready = createExperimentalNodeReplMcpServer(resolveContextFromEnv(), {
    stateDirectory,
    bytePath: resolveExperimentalBytePath(),
    controlEnabled: process.env['NODE_REPL_IO_CONTROL'] !== 'off',
  });
  let stopping: Promise<void> | undefined;
  let retryTimer: ReturnType<typeof setTimeout> | undefined;
  let reportedCleanupFailure = false;
  const signals = ['SIGINT', 'SIGTERM', 'SIGHUP'] as const;
  const shutdown = (): Promise<void> => {
    if (!stopping) {
      stopping = (async () => {
        let runtime: Awaited<typeof ready>;
        try {
          runtime = await ready;
        } catch (error) {
          // A failed factory either proved cleanup already or retained its
          // exact cleanup continuation. Its original error is still reported
          // by runExperimentalServer; cleanup success is independent of it.
          if (error instanceof ExperimentalStartupFailure)
            await error.retryCleanup();
          return;
        }
        try {
          await runtime.dispose();
        } finally {
          await runtime.server.close();
        }
      })().then(
        () => {
          if (retryTimer !== undefined) clearTimeout(retryTimer);
          retryTimer = undefined;
          process.stdin.pause();
          for (const signal of signals)
            process.removeListener(signal, requestShutdown);
          process.stdin.removeListener('end', requestShutdown);
          process.stdin.removeListener('close', requestShutdown);
        },
        (error: unknown) => {
          // A rejected observer is not settlement. Retain the same runtime
          // and event hooks so later attempts can finish its owned cleanup.
          stopping = undefined;
          throw error;
        },
      );
    }
    return stopping;
  };
  const cleanupFailed = (error: unknown) => {
    if (!reportedCleanupFailure) {
      process.stderr.write(
        `Experimental shutdown failed: ${error instanceof Error ? error.message : String(error)}\n`,
      );
      reportedCleanupFailure = true;
    }
    process.exitCode = 1;
    // Keep the executable alive while an exact resource owner is pending.
    // Each retry joins the existing single-flight cleanup; no work is replayed.
    retryTimer ??= setTimeout(() => {
      retryTimer = undefined;
      requestShutdown();
    }, 1000);
  };
  const requestShutdown = () => {
    void shutdown().catch(cleanupFailed);
  };
  for (const signal of signals) process.on(signal, requestShutdown);
  process.stdin.on('end', requestShutdown);
  process.stdin.on('close', requestShutdown);
  try {
    const runtime = await ready;
    runtime.server.server.onclose = requestShutdown;
    if (stopping) {
      await stopping;
      return;
    }
    await runtime.server.connect(new StdioServerTransport());
  } catch (error) {
    await shutdown().catch(cleanupFailed);
    throw error;
  }
}

function isEntryPoint(): boolean {
  try {
    return (
      process.argv[1] !== undefined &&
      import.meta.url === pathToFileURL(realpathSync(process.argv[1])).href
    );
  } catch {
    return false;
  }
}

export async function runExperimentalCli(
  argv: readonly string[],
): Promise<void> {
  if (argv[0] === 'drain') {
    const stateDirectory = resolveExperimentalStateDirectory();
    await probeExperimentalStateFilesystem(stateDirectory, false);
    const { runDrainCli } = await import('./io/drain-cli.js');
    process.exitCode = await runDrainCli(argv.slice(1), {
      stateDirectory,
      stdout: process.stdout,
      stderr: process.stderr,
    });
  } else if (argv[0] === 'artifact') {
    const { readLocalHostId, runCatalogCli } = await import(
      './io/catalog-cli.js'
    );
    const stateDirectory = resolveExperimentalStateDirectory();
    await probeExperimentalStateFilesystem(stateDirectory, false);
    process.exitCode = await runCatalogCli(argv.slice(1), {
      stateDirectory,
      localHostId: await readLocalHostId(stateDirectory),
      stdout: process.stdout,
      stderr: process.stderr,
    });
  } else {
    await runExperimentalServer();
  }
}

if (isEntryPoint()) {
  void runExperimentalCli(process.argv.slice(2)).catch((error: unknown) => {
    process.stderr.write(
      `Experimental server failed: ${error instanceof Error ? error.message : String(error)}\n`,
    );
    process.exitCode = 1;
  });
}
