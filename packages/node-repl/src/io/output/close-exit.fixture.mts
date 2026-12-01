/**
 * Process-exit fixture for bounded close.
 *
 * Opens a real store, writes and finalizes one capture, closes, and prints the
 * elapsed time. It is spawned by `store.test.ts` and is not collected as a test.
 */

import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';

import { createDefaultLimits } from '../limits.js';
import { openOutputStore } from './store.js';

const base = createDefaultLimits();
const limits = {
  ...base,
  cancellation: { ...base.cancellation, cleanupObjectiveMs: 60_000 },
};
const directory = await mkdtemp(join(tmpdir(), 'node-repl-close-'));
const store = await openOutputStore({
  directory,
  installationId: 'installation',
  hostId: 'host',
  brokerInstance: 'broker',
  limits,
  retryTimestamp: () => 1_000,
  backend: 'node-reference',
  version: 'test',
});

const owner = {
  hostId: 'host',
  brokerInstance: 'broker',
  sessionId: 'session',
  generation: 1,
};
const requestId = `r1.1700000000000.${'a'.repeat(32)}`;
const origin = {
  requestId,
  owner,
  workerIncarnation: null,
  streamNumber: 1,
  direction: 'out' as const,
  kind: 'operation' as const,
  operationId: 'op',
  name: 'stdout' as const,
};
const stream = {
  owner,
  workerIncarnation: null,
  operationId: 'op',
  endpointId: null,
  streamNumber: 1,
  kind: 'process-stdout' as const,
  direction: 'out' as const,
  media: 'bytes' as const,
  halfClose: 'unsupported' as const,
  finalOffset: null,
};

const prepared = store.prepare([
  {
    origin,
    stream,
    output: { capture: 'artifact' },
    producerBufferedBytes: 4_096,
    maxBatchBytes: 4_096,
  },
]);
if (!prepared.ok) {
  throw new Error('prepare failed');
}
const record = (phase: 'admitted' | 'started', version: number) => ({
  requestId,
  kind: 'operation',
  canonicalHash: 'hash',
  owner,
  workerIncarnation: null,
  configVersion: 1,
  lookup: { lookupKind: 'session', session: {} },
  reservations: {},
  version,
  phase,
  requestIdTimestamp: 1_000,
  admittedAt: 1_000,
  lifecycleResolvedAt: null,
  reservationsReleased: false,
});
const reservation = prepared.value;
reservation.settleAdmission({
  kind: 'committed',
  record: record('admitted', 1),
  startToken: 'token',
} as never);
await reservation.openSinks(
  { kind: 'committed', record: record('started', 2) } as never,
  new AbortController().signal,
);
const capture = reservation.captures[0];
if (capture === undefined) {
  throw new Error('missing capture');
}
const attempt = capture.tryAppend({
  offset: 0,
  bytes: new Uint8Array(Buffer.from('x', 'utf8')),
  observation: null,
});
if (attempt.kind === 'accepted') {
  await attempt.completion;
}
capture.endProducer({ kind: 'eof', finalOffset: 1 });
await capture.finalizeSinks();

const started = Date.now();
const closed = await store.close();
const elapsed = Date.now() - started;
process.stdout.write(
  `${JSON.stringify({ elapsed, closed: closed.ok ? closed.value : null })}\n`,
);
await rm(directory, { recursive: true, force: true });
