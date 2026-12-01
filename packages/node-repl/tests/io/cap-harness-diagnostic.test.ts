import { expect, it } from 'vitest';
import { cellJson, type CapBroker } from './fixtures/cap/harness.js';

it('reports a missing result with the error prefix and final stderr', async () => {
  const broker = {
    cell: async () => ({
      terminal: 'failed',
      stderrBytes: 25,
      stdoutBytes: 30_000,
      truncated: false,
      text:
        '[node_repl error] EndpointError: the pipe did not appear\nCode: ENDPOINT_MISSING\n' +
        'x'.repeat(30_000) +
        '\n[stderr] last peer output\n',
    }),
  } as unknown as CapBroker;
  await expect(cellJson(broker, 'cell')).rejects.toThrow(
    /terminal=failed[\s\S]*stderrBytes=25[\s\S]*ENDPOINT_MISSING[\s\S]*last peer output/,
  );
});
