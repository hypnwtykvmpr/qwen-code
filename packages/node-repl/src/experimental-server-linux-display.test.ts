import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { Client } from '@modelcontextprotocol/sdk/client/index.js';
import { InMemoryTransport } from '@modelcontextprotocol/sdk/inMemory.js';
import { CallToolResultSchema } from '@modelcontextprotocol/sdk/types.js';
import { afterEach, describe, expect, it, vi } from 'vitest';

// The real probes run with Linux options: the composition of the public
// io_capabilities response is witnessed exactly as a headless Linux host
// produces it, with no product seam added for testability.
vi.mock('./io/linux-display.js', async (importOriginal) => {
  const actual = await importOriginal<typeof import('./io/linux-display.js')>();
  return {
    ...actual,
    probeLinuxDisplay: () =>
      actual.probeLinuxDisplay({ platform: 'linux', env: {} }),
  };
});
vi.mock('./io/macos-permissions.js', async (importOriginal) => {
  const actual =
    await importOriginal<typeof import('./io/macos-permissions.js')>();
  return {
    ...actual,
    probeMacosPermissions: () =>
      actual.probeMacosPermissions({ platform: 'linux' }),
  };
});

import { createExperimentalNodeReplMcpServer } from './experimental-server.js';
import type { CapabilitiesResult, ToolResult } from './io/types.js';

const roots: string[] = [];
function fixture(): string {
  const root = fs.mkdtempSync(
    path.join(os.tmpdir(), 'experimental-linux-display-'),
  );
  roots.push(root);
  return root;
}
function context(root: string) {
  return {
    cwd: root,
    homeDir: os.homedir(),
    tmpRootDir: path.join(root, 'kernels'),
    readableRoots: [root],
  };
}
function payload<T>(value: unknown): T {
  const result = CallToolResultSchema.parse(value);
  const envelope = result.structuredContent as ToolResult<T> | undefined;
  expect(envelope?.ok).toBe(true);
  if (!envelope?.ok) throw new Error('Expected successful canonical result.');
  return envelope.result;
}

afterEach(() => {
  while (roots.length > 0) {
    const root = roots.pop();
    if (root) fs.rmSync(root, { recursive: true, force: true });
  }
});

describe('experimental server capabilities on a Linux host', () => {
  it('composes the macOS sentence with all three Linux display sentences', async () => {
    const root = fixture();
    const runtime = await createExperimentalNodeReplMcpServer(context(root), {
      stateDirectory: path.join(root, 'state'),
      nativeRoot: path.join(root, 'absent-native'),
      envBaseline: {},
      preloadCua: false,
    });
    const client = new Client({ name: 'linux-display-witness', version: '1' });
    const [clientSide, serverSide] = InMemoryTransport.createLinkedPair();
    try {
      await runtime.server.connect(serverSide);
      await client.connect(clientSide);
      const capabilities = payload<CapabilitiesResult>(
        await client.callTool({ name: 'io_capabilities', arguments: {} }),
      );
      for (const name of [
        'io.desktop.accessibility',
        'io.desktop.screenshot',
      ] as const) {
        const feature = capabilities.capabilities.features[name];
        expect(feature.supported).toBe(false);
        if (!feature.supported) {
          expect(feature.detail).toContain('Not a macOS host');
          expect(feature.detail).toContain('X11:');
          expect(feature.detail).toContain('XWayland:');
          expect(feature.detail).toContain('native Wayland desktop operation');
        }
      }
      const input = capabilities.capabilities.features['io.desktop.input'];
      expect(input.supported).toBe(false);
      if (!input.supported) {
        expect(input.detail).not.toContain('Not a macOS host');
        expect(input.detail).toContain('X11:');
        expect(input.detail).toContain('XWayland:');
        expect(input.detail).toContain('native Wayland desktop operation');
      }
    } finally {
      await client.close();
      await runtime.dispose();
      await runtime.server.close();
    }
  }, 30000);
});
