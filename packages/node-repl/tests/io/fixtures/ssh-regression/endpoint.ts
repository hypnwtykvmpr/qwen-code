/**
 * @license
 * Copyright 2026 Qwen Team
 * SPDX-License-Identifier: Apache-2.0
 */

/**
 * PTY-05.1 ssh-regression endpoint.
 *
 * The preferred endpoint is a loopback `sshd` this file provisions itself: a
 * scratch directory under the OS temp root holds a fresh host key, a fresh
 * client key, an authorized-keys file and an sshd_config that listens on
 * 127.0.0.1 at a free port with public-key authentication only. The daemon runs
 * in the foreground (`-D -e`), hidden, as the current user, and is stopped
 * through the child handle this file owns. Nothing outside the scratch
 * directory is read or written: no service, no user ssh configuration, no
 * known-hosts file, no firewall rule.
 *
 * Only when that daemon cannot be provisioned is an endpoint named by the
 * environment variable `NODE_REPL_IO_SSH_TARGET` used (it must reach a POSIX
 * shell with non-interactive authentication). Set `NODE_REPL_IO_SSH_CLIENT`
 * to choose an SSH executable for that target. When neither is available the
 * provisioner returns no endpoint and the list of exact problems, and every
 * case that needs an endpoint fails with that list.
 */

import { spawn, spawnSync, type ChildProcess } from 'node:child_process';
import fs from 'node:fs';
import net from 'node:net';
import os from 'node:os';
import path from 'node:path';
import { fileURLToPath } from 'node:url';

export const SSH_TARGET_VARIABLE = 'NODE_REPL_IO_SSH_TARGET';
const SSH_CLIENT_VARIABLE = 'NODE_REPL_IO_SSH_CLIENT';

/** The non-POSIX remote side; used only on a self-provisioned Windows sshd. */
export const REMOTE_FIXTURE = path.join(
  path.dirname(fileURLToPath(import.meta.url)),
  'remote.cjs',
);

export type RemoteShell = 'posix' | 'cmd' | 'powershell';

export interface SshEndpoint {
  readonly kind: 'self-provisioned' | 'env-target';
  /** Absolute path of the ssh client. */
  readonly ssh: string;
  /** Every client argument before the remote command, destination last. */
  readonly clientArgs: readonly string[];
  readonly shell: RemoteShell;
  readonly description: string;
  close(): Promise<void>;
}

export interface EndpointResult {
  readonly endpoint: SshEndpoint | null;
  /** Every reason an endpoint kind was not usable, in the order tried. */
  readonly problems: readonly string[];
}

const windows = process.platform === 'win32';
const exe = (name: string): string => (windows ? `${name}.exe` : name);

function isFile(candidate: string): boolean {
  try {
    return fs.statSync(candidate).isFile();
  } catch {
    return false;
  }
}

function pathEntries(): string[] {
  return (process.env['PATH'] ?? '')
    .split(path.delimiter)
    .filter((entry) => entry.length > 0);
}

interface Tools {
  readonly ssh: string;
  readonly sshd: string;
  readonly keygen: string;
}

/** Locates sshd, ssh and ssh-keygen, preferring one installation for all. */
function locateTools(): Tools | string {
  if (windows) {
    const roots = [
      process.env['ProgramFiles'] &&
        path.join(process.env['ProgramFiles'], 'OpenSSH'),
      process.env['SystemRoot'] &&
        path.join(process.env['SystemRoot'], 'System32', 'OpenSSH'),
      ...pathEntries(),
    ].filter((entry): entry is string => typeof entry === 'string');
    for (const root of roots) {
      const tools = {
        ssh: path.join(root, exe('ssh')),
        sshd: path.join(root, exe('sshd')),
        keygen: path.join(root, exe('ssh-keygen')),
      };
      if (isFile(tools.ssh) && isFile(tools.sshd) && isFile(tools.keygen))
        return tools;
    }
    return `no directory holds sshd.exe, ssh.exe and ssh-keygen.exe together (searched ${roots.join(
      ', ',
    )})`;
  }
  const sbin = [
    '/usr/sbin',
    '/usr/local/sbin',
    '/opt/homebrew/sbin',
    '/usr/bin',
    '/usr/local/bin',
    '/opt/homebrew/bin',
  ];
  const find = (name: string, dirs: string[]): string | undefined =>
    dirs.map((dir) => path.join(dir, name)).find(isFile);
  const sshd = find('sshd', [...sbin, ...pathEntries()]);
  const ssh = find('ssh', [...pathEntries(), ...sbin]);
  const keygen = find('ssh-keygen', [...pathEntries(), ...sbin]);
  const missing = [
    sshd === undefined ? 'sshd' : null,
    ssh === undefined ? 'ssh' : null,
    keygen === undefined ? 'ssh-keygen' : null,
  ].filter((entry) => entry !== null);
  if (missing.length > 0 || !sshd || !ssh || !keygen)
    return `missing ${missing.join(', ')} (searched PATH and ${sbin.join(', ')})`;
  return { ssh, sshd, keygen };
}

function locateClient(): string | undefined {
  const dirs = windows
    ? [
        process.env['ProgramFiles'] &&
          path.join(process.env['ProgramFiles'], 'OpenSSH'),
        process.env['SystemRoot'] &&
          path.join(process.env['SystemRoot'], 'System32', 'OpenSSH'),
        ...pathEntries(),
      ].filter((entry): entry is string => typeof entry === 'string')
    : [...pathEntries(), '/usr/bin', '/usr/local/bin', '/opt/homebrew/bin'];
  return dirs.map((dir) => path.join(dir, exe('ssh'))).find(isFile);
}

function freePort(): Promise<number> {
  return new Promise((resolve, reject) => {
    const server = net.createServer();
    server.once('error', reject);
    server.listen(0, '127.0.0.1', () => {
      const address = server.address();
      const port = typeof address === 'object' && address ? address.port : 0;
      server.close(() => resolve(port));
    });
  });
}

function run(
  program: string,
  args: string[],
  timeoutMs = 20_000,
): {
  status: number | null;
  stdout: string;
  stderr: string;
  signal: NodeJS.Signals | null;
  error?: Error;
} {
  const result = spawnSync(program, args, {
    windowsHide: true,
    encoding: 'utf8',
    timeout: timeoutMs,
    stdio: ['ignore', 'pipe', 'pipe'],
  });
  return {
    status: result.status,
    stdout: String(result.stdout ?? ''),
    stderr: String(result.stderr ?? ''),
    signal: result.signal,
    ...(result.error ? { error: result.error } : {}),
  };
}

const pause = (ms: number): Promise<void> =>
  new Promise((resolve) => setTimeout(resolve, ms));

/** Keeps failure evidence bounded and strips control noise. */
function evidenceLine(line: string): string {
  return line
    .replace(/[^\t\n\r\u0020-\u007e\u0080-\uffff]/g, '')
    .trim()
    .slice(0, 240);
}

function stageEvidence(stderr: string, pattern: RegExp): string {
  const lines = stderr
    .split(/\r?\n/)
    .map(evidenceLine)
    .filter(
      (line) =>
        line.length > 0 &&
        !/BEGIN [A-Z ]*PRIVATE KEY|private key blob/i.test(line) &&
        pattern.test(line),
    );
  return lines.slice(-5).join(' | ').slice(-900);
}

function stderrTail(stderr: string): string {
  return stderr
    .trim()
    .split(/\r?\n/)
    .map(evidenceLine)
    .filter(
      (line) =>
        line.length > 0 &&
        !/BEGIN [A-Z ]*PRIVATE KEY|private key blob/i.test(line),
    )
    .slice(-2)
    .join(' | ')
    .slice(-480);
}

function probeEvidence(
  kind: string,
  started: number,
  deadline: number,
  result: ReturnType<typeof run>,
): string {
  const now = Date.now();
  const negotiation = stageEvidence(
    result.stderr,
    /SSH_PROTO|SSH2_MSG|Connecting to|Connection established|Local version string|protocol|kex|key exchange|host key|cipher|MAC|compression/i,
  );
  const auth = stageEvidence(
    result.stderr,
    /Authenticating|Authentication|publickey|Authenticated|Offering|accepts key|Permission denied|signing/i,
  );
  const command = stageEvidence(
    result.stderr,
    /Sending command|exec request|exec|channel|session|command/i,
  );
  return (
    `${kind}: elapsed=${now - started}ms remaining=${Math.max(0, deadline - now)}ms ` +
    `status=${String(result.status)} signal=${String(result.signal)}` +
    (result.error ? ` spawnError=${result.error.message}` : '') +
    ` stderrTail=[${stderrTail(result.stderr)}]` +
    ` clientNegotiation=[${negotiation}] clientAuth=[${auth}] clientCommand=[${command}]`
  );
}

function daemonEvidence(log: readonly string[]): string {
  return log
    .join('')
    .split(/\r?\n/)
    .map(evidenceLine)
    .filter((line) => line.length > 0)
    .slice(-12)
    .join(' | ')
    .slice(-3000);
}

/**
 * Identifies the remote shell from what one probe printed. cmd expands
 * `%OS%`; PowerShell expands `$PSVersionTable`; a POSIX shell expands neither
 * of those but answers `uname`.
 */
async function probeShell(
  ssh: string,
  clientArgs: readonly string[],
  deadline: number,
  listenerElapsedMs: number | null = null,
): Promise<RemoteShell | string> {
  const detailed = listenerElapsedMs !== null;
  let last = '';
  const attempts: string[] = [];
  while (Date.now() < deadline) {
    let begun = Date.now();
    const cmd = run(ssh, [...clientArgs, 'echo %OS%'], 15_000);
    if (detailed)
      attempts.push(probeEvidence('cmd-probe', begun, deadline, cmd));
    if (cmd.status === 0 && cmd.stdout.trim() === 'Windows_NT') return 'cmd';
    if (cmd.status === 0 || cmd.status === 1) {
      begun = Date.now();
      const ps = run(
        ssh,
        [...clientArgs, '$PSVersionTable.PSVersion.Major'],
        15_000,
      );
      if (detailed)
        attempts.push(probeEvidence('powershell-probe', begun, deadline, ps));
      if (ps.status === 0 && /^\d+$/.test(ps.stdout.trim()))
        return 'powershell';
      begun = Date.now();
      const posix = run(ssh, [...clientArgs, 'uname -s'], 15_000);
      if (detailed)
        attempts.push(probeEvidence('posix-probe', begun, deadline, posix));
      if (posix.status === 0 && posix.stdout.trim().length > 0) return 'posix';
      last = detailed
        ? `probe answered status ${String(posix.status)}: ${stderrTail(posix.stderr)}`
        : `probe answered status ${String(posix.status)}: ${posix.stderr.trim()}`;
      if (cmd.status === 0) break;
    } else {
      let detail = cmd.error?.message ?? cmd.stderr.trim();
      if (detailed)
        detail = cmd.error
          ? `${cmd.error.message}; stderrTail=${stderrTail(cmd.stderr)}`
          : stderrTail(cmd.stderr);
      last = `connection status ${String(cmd.status)}: ${detail}`;
    }
    await pause(250);
  }
  if (!detailed) return last || 'the endpoint never answered a probe';
  const detail = `listenerElapsed=${listenerElapsedMs}ms; ${attempts.join('; ')}`;
  const bounded =
    detail.length <= 6000
      ? detail
      : `truncated=${detail.length - 5800}; ${detail.slice(-5800)}`;
  return `${last || 'the endpoint never answered a probe'}; probeEvidence ${bounded}`;
}

const forward = (value: string): string => value.split(path.sep).join('/');

async function selfProvisioned(): Promise<SshEndpoint | string> {
  const tools = locateTools();
  if (typeof tools === 'string') return `self-provisioned sshd: ${tools}`;
  const scratch = fs.mkdtempSync(path.join(os.tmpdir(), 'pty05-sshd-'));
  const cleanup = (): void => {
    try {
      fs.rmSync(scratch, { recursive: true, force: true });
    } catch {
      // The temp root's own cleanup can take what a dying daemon still holds.
    }
  };
  const hostKey = path.join(scratch, 'host_ed25519');
  const clientKey = path.join(scratch, 'client_ed25519');
  for (const key of [hostKey, clientKey]) {
    const made = run(tools.keygen, [
      '-q',
      '-t',
      'ed25519',
      '-N',
      '',
      '-C',
      'pty05',
      '-f',
      key,
    ]);
    if (made.status !== 0) {
      cleanup();
      return `self-provisioned sshd: ssh-keygen failed (${String(
        made.status,
      )}): ${made.error?.message ?? made.stderr.trim()}`;
    }
  }
  const authorized = path.join(scratch, 'authorized_keys');
  fs.copyFileSync(`${clientKey}.pub`, authorized);
  const config = path.join(scratch, 'sshd_config');
  const log: string[] = [];

  for (let attempt = 0; attempt < 3; attempt += 1) {
    const port = await freePort();
    // Options a given sshd build may not know; dropped when `-t` rejects them.
    let optional = windows
      ? ['PerSourcePenalties no']
      : ['UsePAM no', 'PerSourcePenalties no'];
    const write = (): void =>
      fs.writeFileSync(
        config,
        [
          `Port ${port}`,
          'ListenAddress 127.0.0.1',
          'AddressFamily inet',
          `HostKey ${forward(hostKey)}`,
          `AuthorizedKeysFile ${forward(authorized)}`,
          `PidFile ${forward(path.join(scratch, 'sshd.pid'))}`,
          'PubkeyAuthentication yes',
          'PasswordAuthentication no',
          'KbdInteractiveAuthentication no',
          'StrictModes no',
          'LogLevel VERBOSE',
          ...optional,
          '',
        ].join('\n'),
      );
    write();
    for (;;) {
      const tested = run(tools.sshd, ['-t', '-f', config]);
      if (tested.status === 0) break;
      const rejected = optional.find((line) =>
        tested.stderr.includes(line.split(' ')[0]!),
      );
      if (rejected === undefined) {
        cleanup();
        return `self-provisioned sshd: \`sshd -t\` rejected the scratch config (${String(
          tested.status,
        )}): ${tested.error?.message ?? tested.stderr.trim()}`;
      }
      optional = optional.filter((line) => line !== rejected);
      write();
    }

    const daemon: ChildProcess = spawn(tools.sshd, ['-D', '-e', '-f', config], {
      windowsHide: true,
      stdio: ['ignore', 'ignore', 'pipe'],
    });
    daemon.stderr?.on('data', (chunk: Buffer) => {
      log.push(chunk.toString());
      while (log.length > 200) log.shift();
    });
    const exited = new Promise<void>((resolve) => {
      if (daemon.exitCode !== null || daemon.signalCode !== null) resolve();
      daemon.once('exit', () => resolve());
      daemon.once('error', () => resolve());
    });
    const stderrDrained = new Promise<void>((resolve) => {
      const stream = daemon.stderr;
      if (!stream || stream.destroyed || stream.readableEnded) {
        resolve();
        return;
      }
      stream.once('end', () => resolve());
      stream.once('close', () => resolve());
    });
    const user = os.userInfo().username;
    const clientArgs = [
      '-F',
      'none',
      '-T',
      '-i',
      clientKey,
      '-p',
      String(port),
      '-o',
      'IdentitiesOnly=yes',
      '-o',
      'BatchMode=yes',
      '-o',
      'StrictHostKeyChecking=no',
      '-o',
      `UserKnownHostsFile=${path.join(scratch, 'known_hosts')}`,
      '-o',
      'LogLevel=ERROR',
      '-o',
      'ConnectTimeout=10',
      `${user}@127.0.0.1`,
    ];
    const stop = async (drain = false): Promise<void> => {
      const started = Date.now();
      if (daemon.exitCode === null && daemon.signalCode === null) daemon.kill();
      await Promise.race([exited, pause(10_000)]);
      const remaining = 10_000 - (Date.now() - started);
      if (drain && remaining > 0)
        await Promise.race([stderrDrained, pause(remaining)]);
    };
    // Wait for the listener, then identify the remote shell.
    const deadline = Date.now() + 20_000;
    const listenerStarted = Date.now();
    let listenerElapsedMs = 0;
    let listening = false;
    while (Date.now() < deadline && daemon.exitCode === null) {
      listening = await new Promise<boolean>((resolve) => {
        const socket = net.connect(port, '127.0.0.1');
        socket.once('connect', () => {
          socket.destroy();
          resolve(true);
        });
        socket.once('error', () => resolve(false));
      });
      if (listening) {
        listenerElapsedMs = Date.now() - listenerStarted;
        break;
      }
      await pause(100);
    }
    if (!listening) {
      listenerElapsedMs = Date.now() - listenerStarted;
      await stop(true);
      if (attempt < 2) continue;
      cleanup();
      return `self-provisioned sshd: the daemon never listened on 127.0.0.1:${port}; listenerElapsed=${listenerElapsedMs}ms; daemonEvents: ${daemonEvidence(log)}`;
    }
    const probeArgs = clientArgs.map((value) =>
      value === 'LogLevel=ERROR' ? 'LogLevel=DEBUG1' : value,
    );
    const shell = await probeShell(
      tools.ssh,
      probeArgs,
      deadline,
      listenerElapsedMs,
    );
    if (shell !== 'posix' && shell !== 'cmd' && shell !== 'powershell') {
      await stop(true);
      const events = daemonEvidence(log);
      cleanup();
      return `self-provisioned sshd: key authentication to ${user}@127.0.0.1:${port} failed: ${shell}; daemonEvents: ${events}`;
    }
    return {
      kind: 'self-provisioned',
      ssh: tools.ssh,
      clientArgs,
      shell,
      description: `self-provisioned ${tools.sshd} on 127.0.0.1:${port} (remote shell ${shell})`,
      close: async () => {
        await stop();
        cleanup();
      },
    };
  }
  cleanup();
  return 'self-provisioned sshd: no attempt reached a listening daemon';
}

async function environmentTarget(): Promise<SshEndpoint | string> {
  const target = process.env[SSH_TARGET_VARIABLE];
  if (target === undefined || target.trim().length === 0)
    return `${SSH_TARGET_VARIABLE} is not set`;
  const configuredClient = process.env[SSH_CLIENT_VARIABLE]?.trim();
  if (
    configuredClient &&
    (!path.isAbsolute(configuredClient) || !isFile(configuredClient))
  )
    return `${SSH_CLIENT_VARIABLE} must be an absolute path to an existing SSH client`;
  const ssh = configuredClient || locateClient();
  if (ssh === undefined) return `${SSH_TARGET_VARIABLE}: no ssh client found`;
  const clientArgs = [
    '-T',
    '-o',
    'BatchMode=yes',
    '-o',
    'ConnectTimeout=10',
    target.trim(),
  ];
  const shell = await probeShell(ssh, clientArgs, Date.now() + 30_000);
  if (shell !== 'posix')
    return `${SSH_TARGET_VARIABLE}=${target}: a POSIX remote shell is required, the probe found ${shell}`;
  return {
    kind: 'env-target',
    ssh,
    clientArgs,
    shell,
    description: `${SSH_TARGET_VARIABLE}=${target} (remote shell posix)`,
    close: async () => undefined,
  };
}

/** Self-provisioned first; the environment target only as the fallback. */
export async function provisionEndpoint(): Promise<EndpointResult> {
  const problems: string[] = [];
  const own = await selfProvisioned();
  if (typeof own !== 'string') return { endpoint: own, problems };
  problems.push(own);
  const named = await environmentTarget();
  if (typeof named !== 'string') return { endpoint: named, problems };
  problems.push(named);
  return { endpoint: null, problems };
}

const posixSeconds = (ms: number): string =>
  String(Math.max(1, Math.ceil(ms / 1_000)));

/** Harmless remote commands, written for the endpoint's own shell. */
export function remoteCommand(
  endpoint: SshEndpoint,
  mode: 'echo' | 'redirected' | 'holder' | 'hang' | 'flood' | 'cat' | 'emit',
  ...args: Array<string | number>
): string {
  for (const arg of args)
    if (!/^[A-Za-z0-9_.-]+$/.test(String(arg)))
      throw new Error(`remote argument ${String(arg)} is not a plain token`);
  if (endpoint.shell === 'posix') {
    const [a, b, c] = args.map(String);
    switch (mode) {
      case 'echo':
        return `printf '%s\\n' ${a}`;
      case 'redirected':
        return `printf '%s\\n' ${a}; (sleep ${posixSeconds(Number(b))} >/dev/null 2>&1 </dev/null &); exit ${c}`;
      case 'holder':
        return `printf '%s-root\\n' ${a}; (sleep ${posixSeconds(Number(b))}; printf '%s-late\\n' ${a}) & exit 0`;
      case 'hang':
        return `printf '%s\\n' ${a}; sleep ${posixSeconds(Number(b))}`;
      case 'flood':
        return `head -c ${a} /dev/zero | tr '\\000' x; printf '%s\\n' ${b}`;
      case 'cat':
        return 'cat';
      case 'emit':
        throw new Error(
          'emit needs the node fixture; a POSIX endpoint uses the cat round trip',
        );
    }
  }
  const tail = [mode, ...args.map(String)].join(' ');
  if (endpoint.shell === 'cmd')
    // cmd /c drops the first and last quote of a line that starts with one.
    return `""${process.execPath}" "${REMOTE_FIXTURE}" ${tail}"`;
  const quote = (value: string): string => `'${value.replace(/'/g, "''")}'`;
  return `& ${quote(process.execPath)} ${quote(REMOTE_FIXTURE)} ${tail}; exit $LASTEXITCODE`;
}
