import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import path from 'node:path';
import { expect, it, vi } from 'vitest';
import { NodeReplKernelManager } from '../kernel-manager.js';
import { NodeReplSecurityPolicy } from '../security-policy.js';

it('retires an idle kernel over protocol EOF without process-signal escalation', async () => {
  const root = await mkdtemp(path.join(tmpdir(), 'kernel-retirement-'));
  const manager = new NodeReplKernelManager({
    cwd: root,
    homeDir: root,
    tmpRootDir: path.join(root, 'kernels'),
    readableRoots: [root],
    policy: NodeReplSecurityPolicy.default(),
  });
  const control = manager as unknown as {
    signalProcessTree(handle: unknown, hard: boolean): Promise<void>;
  };
  const escalation = vi.spyOn(control, 'signalProcessTree');
  try {
    expect(
      (
        await manager.exec({
          code: 'nodeRepl.write("ready")',
          timeoutMs: 30_000,
        })
      ).status,
    ).toBe('ok');
    await manager.dispose();
    expect(escalation).not.toHaveBeenCalled();
  } finally {
    await manager.dispose();
    escalation.mockRestore();
    await rm(root, { recursive: true, force: true });
  }
});
