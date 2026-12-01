/**
 * @license
 * Copyright 2026 Qwen Team
 * SPDX-License-Identifier: Apache-2.0
 */

/**
 * ACCEPTANCE ART-01 .. ART-11 (artifact recovery and retention) and TIME-02
 * (line timestamp presentation and timing coverage).
 *
 * Every assertion drives the real experimental broker with the provisioned
 * native bundle over its MCP tool surface. On-disk evidence (manifests, data
 * files) is read from the state directory the broker itself wrote; crash
 * boundaries are reproduced by leaving the exact files a crash at that
 * boundary leaves and then starting the broker on them.
 *
 * A test whose name ends in a defect id such as `[D7]` asserts the contract
 * and is declared `it.fails` while that product defect stands. It turns red
 * when the fix lands; then remove `.fails` and the id.
 */

import { spawnSync } from 'node:child_process';
import fs from 'node:fs';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { afterEach, describe, expect, it } from 'vitest';

import {
  DAY,
  nodeSpec,
  pause,
  readArtifact,
  realNow,
  readStream,
  restartBroker,
  restoreClock,
  runToEnd,
  sha256,
  start,
  startOutputBroker,
  status,
  stdoutOf,
  stdoutReceipt,
  storeDiagnostics,
  waitStatus,
  settled,
  anchored,
  type OutputBroker,
} from './fixtures/output/harness.js';
import { cellJson } from './fixtures/cap/harness.js';
import { createDefaultLimits } from '../../src/io/limits.js';
import { workerFixturePath } from '../../src/test-support/native-fixtures.js';
import type {
  ArtifactReceipt,
  IoSpec,
  LimitSet,
  OperationStatus,
} from '../../src/io/types.js';

const brokers: OutputBroker[] = [];
const scratch: string[] = [];

async function broker(
  options: Parameters<typeof startOutputBroker>[0] = {},
): Promise<OutputBroker> {
  const started = await startOutputBroker(options);
  brokers.push(started);
  return started;
}

async function restart(
  current: OutputBroker,
  options: Parameters<typeof startOutputBroker>[0] = {},
): Promise<OutputBroker> {
  brokers.splice(brokers.indexOf(current), 1);
  const next = await restartBroker(current, options);
  brokers.push(next);
  return next;
}

afterEach(async () => {
  restoreClock();
  for (const started of brokers.splice(0)) await started.close();
  for (const directory of scratch.splice(0))
    fs.rmSync(directory, { recursive: true, force: true });
});

function limitsWith(edit: (limits: LimitSet) => void): LimitSet {
  const limits = createDefaultLimits();
  edit(limits);
  return limits;
}

/** Deterministic, position-dependent payload so a misplaced byte is visible. */
function payloadScript(bytes: number): string {
  return `const n=${bytes};const b=Buffer.alloc(n);for(let i=0;i<n;i++)b[i]=97+((i*7+(i>>8))%26);process.stdout.write(b)`;
}
/**
 * The native worker fixture closes its inherited stdout handle itself and then
 * stays alive until owned cleanup. A Node child cannot do this on Windows:
 * `uv_fs_close` does not close fd <= 2, so its stdout pipe never reaches EOF.
 */
/** Writes `bytes` of the fixture pattern, closes stdout and keeps running. */
function earlyEofSpec(bytes: number, extra: Record<string, unknown> = {}) {
  return {
    kind: 'spawn',
    program: workerFixturePath(),
    mode: 'bytes',
    args: ['consumer-eof-idle', '1', String(bytes)],
    ...extra,
  } as IoSpec;
}

/** Settled, with the stdout receipt published and its deadline resolved. */
const anchoredReceipt = (value: OperationStatus): boolean =>
  anchored(value) && (stdoutOf(value)?.artifact ?? null) !== null;

/** Waits until the broker has observed stdout EOF while the owner lives. */
async function waitEarlyEof(
  b: OutputBroker,
  operation: string,
  total: number,
): Promise<OperationStatus> {
  return waitStatus(
    b,
    operation,
    (value) => stdoutOf(value)?.finalOffset === total,
    'stdout EOF observed while the owner is live',
    20_000,
  );
}

/** The fixture's own byte pattern: index modulo 251. */
function eofPayload(bytes: number): Buffer {
  const out = Buffer.alloc(bytes);
  for (let index = 0; index < bytes; index++) out[index] = index % 251;
  return out;
}
function payload(bytes: number): Buffer {
  const b = Buffer.alloc(bytes);
  for (let i = 0; i < bytes; i++) b[i] = 97 + ((i * 7 + (i >> 8)) % 26);
  return b;
}

// ---------------------------------------------------------------------------

describe('ART-01.1 generation-independent artifact receipts', () => {
  it('ART-01.1 carries host, one tagged origin, exact length, state, digest and expiry, matching the manifest', async () => {
    const b = await broker();
    const caps = await b.capabilitiesResult();
    const run = await runToEnd(
      b,
      nodeSpec(payloadScript(20_000), { digest: 'sha-256' }),
    );
    const receipt = stdoutReceipt(run.status);
    const expected = payload(20_000);

    expect(receipt.hostId).toBe(caps.hostId);
    expect(typeof receipt.installationId).toBe('string');
    expect(receipt.byteRange).toEqual({ start: 0, end: expected.length });
    expect(receipt.state).toBe('complete');
    expect(receipt.digest).toEqual({
      algorithm: 'sha-256',
      hex: sha256(expected),
    });
    expect(receipt.origin).toMatchObject({
      kind: 'operation',
      operationId: run.operationId,
      name: 'stdout',
      requestId: run.requestId,
      streamNumber: 1,
      direction: 'out',
      owner: run.status.owner,
      workerIncarnation: run.status.workerIncarnation,
    });
    expect(receipt.origin).not.toHaveProperty('endpointId');
    expect(receipt.origin.owner.hostId).toBe(receipt.hostId);
    expect(receipt.retentionDeadline).not.toBeNull();
    expect(receipt.expiresAt).toBe(
      new Date(receipt.retentionDeadline!).toISOString(),
    );

    // The manifest declares the same origin, not a separately kept copy, and
    // stores no absolute path.
    const manifest = b.manifest(receipt.artifactId);
    expect(manifest['origin']).toEqual(receipt.origin);
    expect(manifest['byteRange']).toEqual(receipt.byteRange);
    expect(manifest['digest']).toEqual(receipt.digest);
    expect(manifest['retentionDeadline']).toBe(receipt.retentionDeadline);
    const text = JSON.stringify(manifest);
    expect(text).not.toContain(b.root.replaceAll('\\', '\\\\'));
    expect(text).not.toContain(b.root);

    const read = await readArtifact(b, receipt.receiptId);
    expect(read.bytes.length).toBe(expected.length);
    expect(read.bytes.equals(expected)).toBe(true);
  });

  it('ART-01.1 stays retrievable after session reset, session close and broker restart without a live session', async () => {
    let b = await broker();
    const run = await runToEnd(b, nodeSpec(payloadScript(30_000)));
    const receipt = stdoutReceipt(run.status);
    const expected = payload(30_000);
    const check = async (label: string) => {
      const read = await readArtifact(b, receipt.receiptId);
      expect(read.bytes.length, label).toBe(expected.length);
      expect(sha256(read.bytes), label).toBe(sha256(expected));
      const view = await b.ok<{ artifact: ArtifactReceipt }>('io_artifact', {
        receipt: receipt.receiptId,
      });
      // Capture-time provenance is preserved, never replaced by current state.
      expect(view.artifact.origin, label).toEqual(receipt.origin);
      expect(view.artifact.retentionDeadline, label).toBe(
        receipt.retentionDeadline,
      );
    };

    const reset = await b.ok<{
      session: { handle: string; generation: number };
    }>('js_reset', { session: await b.session(), requestId: b.requestId() });
    expect(reset.session.generation).toBe(2);
    await check('after reset');

    await b.ok('session_close', { session: reset.session.handle });
    await check('after close');

    const before = await b.capabilitiesResult();
    b = await restart(b);
    const after = await b.capabilitiesResult();
    expect(after.brokerInstance).not.toBe(before.brokerInstance);
    await check('after restart');
    // The recorded producer is the capture-time broker, not the restarted one.
    expect(receipt.origin.owner.brokerInstance).toBe(before.brokerInstance);
    const listed = await b.ok<{ artifacts: ArtifactReceipt[] }>(
      'io_artifact_list',
      {},
    );
    expect(listed.artifacts.map((entry) => entry.receiptId)).toContain(
      receipt.receiptId,
    );
  });

  it('ART-01.1 a retained endpoint capture carries its own endpoint origin and never an operation identity', async () => {
    let b = await broker();
    const file = path.join(b.root, 'endpoint-origin.txt');
    fs.writeFileSync(file, 'endpoint-origin-bytes');
    const opened = await cellJson<{ endpointId: string; requestId: string }>(
      b,
      `const requestId = nodeRepl.io.newRequestId();
const source = await nodeRepl.io.file.source({ requestId, path: ${JSON.stringify(file)}, consumerMode: 'retained' });
globalThis.__artOrigin = source;
nodeRepl.write('RESULT ' + JSON.stringify({ endpointId: source.endpoint.endpointId, requestId }));`,
    );
    // Drain the source so the capture holds the whole file before closing.
    let drained = '';
    const deadline = Date.now() + 20_000;
    while (drained.length < 21 && Date.now() < deadline) {
      const page = await b.ok<{ data: string }>('io_read', {
        session: await b.session(),
        selector: {
          endpointId: opened.endpointId,
          streamNumber: 1,
          direction: 'out',
        },
        cursor: 0,
        maxBytes: 64,
        decoder: 'utf-8',
      });
      drained = page.data;
      if (drained.length < 21) await pause(20);
    }
    await cellJson(
      b,
      `await globalThis.__artOrigin.close(); nodeRepl.write('RESULT {}');`,
    );
    const lookup = await b.ok<{
      endpoint: { capture: ArtifactReceipt | null };
    }>('io_lookup', { requestId: opened.requestId });
    const receipt = lookup.endpoint.capture!;
    expect(receipt.origin).toMatchObject({
      kind: 'endpoint',
      endpointId: opened.endpointId,
      endpointKind: 'file-source',
      requestId: opened.requestId,
    });
    expect(receipt.origin).not.toHaveProperty('operationId');
    expect(b.manifest(receipt.artifactId)['origin']).toEqual(receipt.origin);

    b = await restart(b);
    const view = await b.ok<{ artifact: ArtifactReceipt }>('io_artifact', {
      receipt: receipt.receiptId,
    });
    expect(view.artifact.origin).toEqual(receipt.origin);
    const read = await readArtifact(b, receipt.receiptId);
    expect(read.bytes.toString()).toBe('endpoint-origin-bytes');
  });

  it('ART-01.1 receipt lookup is installation-scoped and provenance never authorizes a read elsewhere', async () => {
    const b = await broker();
    const run = await runToEnd(b, nodeSpec(payloadScript(12_000)));
    const receipt = stdoutReceipt(run.status);

    const other = await broker();
    const missing = await other.refused('io_artifact_read', {
      receipt: receipt.receiptId,
      maxBytes: 64,
      decoder: 'utf-8',
    });
    expect(missing.code).toBe('ARTIFACT_NOT_FOUND');

    // Copying the managed files into another installation does not make that
    // installation serve them as its own.
    const root = fs.mkdtempSync(path.join(path.dirname(b.root), 'io-art-'));
    scratch.push(root);
    const state = path.join(root, 'state');
    fs.mkdirSync(path.join(state, 'artifacts'), { recursive: true });
    for (const name of fs.readdirSync(b.artifactsDirectory()))
      fs.copyFileSync(
        path.join(b.artifactsDirectory(), name),
        path.join(state, 'artifacts', name),
      );
    const foreign = await broker({ root, stateDirectory: state });
    const copied = await foreign.call<{ data: string }>('io_artifact_read', {
      receipt: receipt.receiptId,
      maxBytes: 64,
      decoder: 'utf-8',
    });
    expect(copied.ok).toBe(false);
  });

  it('ART-01.1 stays retrievable until retention expiry and is refused after it', async () => {
    const b = await broker();
    const run = await runToEnd(b, nodeSpec(payloadScript(10_000)));
    const receipt = stdoutReceipt(run.status);
    const deadline = receipt.retentionDeadline!;

    await b.holdAt(deadline - 1);
    const before = await readArtifact(b, receipt.receiptId);
    expect(before.bytes.equals(payload(10_000))).toBe(true);

    await b.holdAt(deadline);
    const expired = await b.refused('io_artifact_read', {
      receipt: receipt.receiptId,
      maxBytes: 64,
      decoder: 'utf-8',
    });
    expect(expired.code).toBe('ARTIFACT_EXPIRED');
  });
});

// ---------------------------------------------------------------------------

describe('ART-03.1 byte-zero capture and honest partial output', () => {
  it('ART-03.1 spools the complete prefix from byte zero, including the preview, with the exact retained range', async () => {
    const b = await broker();
    const total = 100_000;
    const run = await runToEnd(b, nodeSpec(payloadScript(total)));
    const expected = payload(total);
    const stream = run.status.streams[0]!;
    expect(stream.disposition).toBe('complete');
    expect(stream.counters).toMatchObject({
      accepted: total,
      retained: total,
      discarded: 0,
    });
    const receipt = stdoutReceipt(run.status);
    expect(receipt.byteRange).toEqual({ start: 0, end: total });
    const read = await readArtifact(b, receipt.receiptId);
    expect(sha256(read.bytes.subarray(0, 8192))).toBe(
      sha256(expected.subarray(0, 8192)),
    );
    expect(sha256(read.bytes.subarray(total - 8192))).toBe(
      sha256(expected.subarray(total - 8192)),
    );
    expect(read.bytes.equals(expected)).toBe(true);
    // The preview shown at run time is the same byte-zero prefix.
    const preview = await b.ok<{
      preview: { streams: Array<{ text: string }> };
    }>('io_artifact', { receipt: receipt.receiptId });
    const text = preview.preview.streams[0]!.text;
    expect(text.length).toBeGreaterThan(0);
    expect(expected.subarray(0, text.length).toString('latin1')).toBe(text);
  });

  it('ART-03.1 a capture limit stops the operation with a resource result and retains the exact prefix', async () => {
    const limit = 200_000;
    const b = await broker({
      limits: limitsWith((limits) => {
        limits.artifacts.perOperationBytes = limit;
      }),
    });
    const total = 600_000;
    const run = await runToEnd(b, nodeSpec(payloadScript(total)));
    const expected = payload(total);
    expect(run.status.terminal).not.toBe('succeeded');
    expect(run.status.terminalCause).toMatchObject({
      kind: 'resource',
      error: {
        code: 'ARTIFACT_QUOTA_EXCEEDED',
        dimension: 'artifacts.perOperationBytes',
      },
    });
    const stream = run.status.streams[0]!;
    expect(stream.outputComplete).toBe(false);
    expect(stream.disposition).not.toBe('complete');
    const retained = stream.counters.retained;
    expect(retained).toBeGreaterThan(0);
    expect(retained).toBeLessThanOrEqual(limit);
    // The retained prefix is exact from byte zero and readable.
    const bytes = await readStream(b, run.operationId);
    expect(bytes.length).toBe(retained);
    expect(bytes.equals(expected.subarray(0, retained))).toBe(true);
    // No final-success record claims more than was retained.
    const receipt = stream.artifact;
    if (receipt !== null) {
      expect(receipt.state).not.toBe('complete');
      expect(receipt.byteRange).toEqual({ start: 0, end: retained });
    }
  });
});

// ---------------------------------------------------------------------------

/** Copies a state directory as a crash would leave it, minus the live lock. */
function crashSnapshot(stateDirectory: string, into: string): void {
  fs.cpSync(stateDirectory, into, {
    recursive: true,
    filter: (source) => path.basename(source) !== 'journal.lock',
  });
}

function listed(b: OutputBroker): Promise<{ artifacts: ArtifactReceipt[] }> {
  return b.ok<{ artifacts: ArtifactReceipt[] }>('io_artifact_list', {});
}

function byOperation(
  artifacts: readonly ArtifactReceipt[],
  operationId: string,
): ArtifactReceipt | undefined {
  return artifacts.find(
    (entry) =>
      entry.origin.kind === 'operation' &&
      entry.origin.operationId === operationId,
  );
}

/** Every JSON frame in the journal, found by brace matching outside strings. */
function journalFrames(text: string): Array<Record<string, unknown>> {
  const frames: Array<Record<string, unknown>> = [];
  let from = 0;
  for (;;) {
    const begin = text.indexOf('{"v":1', from);
    if (begin < 0) return frames;
    let depth = 0;
    let inString = false;
    let end = -1;
    for (let index = begin; index < text.length; index++) {
      const char = text[index];
      if (inString) {
        if (char === '\\') index += 1;
        else if (char === '"') inString = false;
      } else if (char === '"') inString = true;
      else if (char === '{') depth += 1;
      else if (char === '}' && --depth === 0) {
        end = index + 1;
        break;
      }
    }
    if (end < 0) return frames;
    frames.push(JSON.parse(text.slice(begin, end)) as Record<string, unknown>);
    from = end;
  }
}

/** Stops a broker without deleting its directories, as before a restart. */
async function stopBroker(b: OutputBroker): Promise<void> {
  brokers.splice(brokers.indexOf(b), 1);
  await b.client.close().catch(() => undefined);
  await b.runtime.dispose().catch(() => undefined);
  await b.runtime.server.close().catch(() => undefined);
}

function scratchRoot(near: string, prefix: string): string {
  const root = fs.mkdtempSync(path.join(path.dirname(near), prefix));
  scratch.push(root);
  return root;
}

describe('ART-02.1 manifest commit order and crash recovery', () => {
  it('ART-02.1 acknowledges a capture only after its data is renamed and its manifest finalized', async () => {
    const b = await broker();
    const started = await start(b, nodeSpec(payloadScript(40_000)));
    let observed: OperationStatus | null = null;
    const deadline = Date.now() + 60_000;
    while (observed === null && Date.now() < deadline) {
      const current = await status(b, started.operationId);
      const receipt = stdoutOf(current)?.artifact ?? null;
      if (receipt !== null) {
        // The first acknowledgement seen: the finalized manifest and the final
        // data file must already exist.
        const manifest = b.manifest(receipt.artifactId);
        expect(manifest['finalizedAt']).not.toBeNull();
        expect(manifest['state']).toBe(receipt.state);
        expect(manifest['partialFile']).toBeNull();
        const data = path.join(
          b.artifactsDirectory(),
          `${receipt.artifactId}.bin`,
        );
        expect(fs.statSync(data).size).toBe(receipt.byteRange.end);
        expect(
          fs.existsSync(
            path.join(b.artifactsDirectory(), `${receipt.artifactId}.partial`),
          ),
        ).toBe(false);
        observed = current;
      } else {
        await pause(2);
      }
    }
    expect(observed).not.toBeNull();
  });

  it('ART-02.1 a crash at every commit boundary leaves a discoverable record that is never upgraded', async () => {
    let b = await broker();
    const names = [
      'after-rename-before-manifest',
      'manifest-written-not-renamed',
      'finalized-before-ack',
      'finalized-partial-before-ack',
      'complete-with-short-data',
      'complete-with-missing-data',
      'complete-with-digest-mismatch',
    ] as const;
    type Boundary = (typeof names)[number];
    const runs = new Map<
      Boundary,
      { operationId: string; receipt: ArtifactReceipt }
    >();
    for (const name of names) {
      const run = await runToEnd(
        b,
        nodeSpec(payloadScript(16_384), { digest: 'sha-256' }),
      );
      runs.set(name, {
        operationId: run.operationId,
        receipt: stdoutReceipt(run.status),
      });
    }
    const directory = b.artifactsDirectory();
    const file = (name: Boundary, suffix: string) =>
      path.join(directory, `${runs.get(name)!.receipt.artifactId}${suffix}`);
    const ackManifest = b.manifest(
      runs.get('finalized-before-ack')!.receipt.artifactId,
    );
    const root = b.root;
    const state = b.stateDirectory;
    await stopBroker(b);

    fs.rmSync(file('after-rename-before-manifest', '.manifest.json'));
    fs.renameSync(
      file('manifest-written-not-renamed', '.manifest.json'),
      file('manifest-written-not-renamed', '.manifest.json.tmp'),
    );
    const partialPath = file('finalized-partial-before-ack', '.manifest.json');
    const partialManifest = JSON.parse(
      fs.readFileSync(partialPath, 'utf8'),
    ) as Record<string, unknown>;
    fs.writeFileSync(
      partialPath,
      JSON.stringify({ ...partialManifest, state: 'partial' }),
    );
    fs.truncateSync(file('complete-with-short-data', '.bin'), 1000);
    fs.rmSync(file('complete-with-missing-data', '.bin'));
    const flipped = fs.readFileSync(
      file('complete-with-digest-mismatch', '.bin'),
    );
    flipped[100] = flipped[100]! ^ 0xff;
    fs.writeFileSync(file('complete-with-digest-mismatch', '.bin'), flipped);

    b = await broker({ root, stateDirectory: state });
    const after = (await listed(b)).artifacts;
    const matrix: Record<string, string | null> = {};
    for (const name of names)
      matrix[name] =
        byOperation(after, runs.get(name)!.operationId)?.state ?? null;

    // Losing the acknowledgement alone never changes the finalized state.
    expect(matrix['finalized-before-ack']).toBe('complete');
    expect(matrix['finalized-partial-before-ack']).toBe('partial');
    const ack = byOperation(
      after,
      runs.get('finalized-before-ack')!.operationId,
    )!;
    expect(ack.retentionDeadline).toBe(ackManifest['retentionDeadline']);
    // Data that is missing or short is never complete.
    expect(matrix['complete-with-short-data']).toBe('uncertain');
    expect(matrix['complete-with-missing-data']).toBe('uncertain');
    // The reconciled manifest keeps the receipt's tagged origin.
    for (const name of names) {
      const entry = byOperation(after, runs.get(name)!.operationId);
      if (entry !== undefined)
        expect(entry.origin, name).toEqual(runs.get(name)!.receipt.origin);
    }
    // A recorded digest that no longer verifies does not keep `complete`.
    expect.soft(matrix['complete-with-digest-mismatch']).not.toBe('complete');
    // Every boundary, including data without a finalized manifest, is a
    // discoverable record and never a complete one.
    expect.soft(matrix['after-rename-before-manifest']).toBe('uncertain');
    expect.soft(matrix['manifest-written-not-renamed']).toBe('uncertain');
  });

  it('ART-02.1 a crash during data writes leaves a discoverable partial or uncertain record of the exact prefix', async () => {
    const b = await broker();
    const total = 30_000;
    const started = await start(
      b,
      nodeSpec(`${payloadScript(total)};setTimeout(()=>{},120000)`),
    );
    await waitStatus(
      b,
      started.operationId,
      (value) => (stdoutOf(value)?.counters.retained ?? 0) >= total,
      'prefix spooled',
    );
    const root = scratchRoot(b.root, 'io-art-crash-');
    const state = path.join(root, 'state');
    crashSnapshot(b.stateDirectory, state);
    await b.ok('io_cancel', {
      session: await b.session(),
      operation: started.operationId,
    });

    const recovered = await broker({ root, stateDirectory: state });
    const entry = byOperation(
      (await listed(recovered)).artifacts,
      started.operationId,
    );
    expect(entry).toBeDefined();
    expect(['partial', 'uncertain']).toContain(entry!.state);
    const read = await readArtifact(recovered, entry!.receiptId);
    expect(
      read.bytes.equals(payload(total).subarray(0, read.bytes.length)),
    ).toBe(true);
  });

  it('ART-02.1 journals acceptance, launch and terminal boundaries with identity but without secrets or full arguments', async () => {
    const b = await broker();
    const secret = 'art02-' + 'q'.repeat(24) + '-argument';
    const envSecret = 'art02-environment-' + 'z'.repeat(24);
    const script = `process.stdout.write('journal-'+'probe'.repeat(3000))`;
    const run = await runToEnd(
      b,
      nodeSpec(script, undefined, {
        args: ['-e', script, secret],
        env: { ART02_VALUE: envSecret },
      }),
    );
    expect(run.status.terminal).toBe('succeeded');
    const text = fs
      .readFileSync(path.join(b.stateDirectory, 'journal.log'))
      .toString('latin1');
    expect(text).toContain(run.requestId);
    expect(text).toContain(run.operationId);
    expect(text).not.toContain(secret);
    expect(text).not.toContain(envSecret);
    expect(text).not.toContain(script);

    // Acceptance, native start and terminal boundaries are separate frames,
    // each carrying identity and ownership; the terminal frame names the
    // artifact.
    const frames = journalFrames(text)
      .map((frame) => (frame['put'] ?? null) as Record<string, unknown> | null)
      .filter((put) => put !== null && put['requestId'] === run.requestId)
      .map(
        (put) =>
          put as {
            phase: string;
            owner: unknown;
            workerIncarnation: string | null;
            lookup: { operation: OperationStatus };
          },
      );
    // Later updates of the same boundary may add frames; the boundaries
    // themselves appear in order, once each.
    const phases = frames
      .map((put) => put.phase)
      .filter((phase, index, all) => index === 0 || all[index - 1] !== phase);
    expect(phases).toEqual(['admitted', 'started', 'terminal']);
    for (const put of frames) {
      expect(put.owner).toEqual(run.status.owner);
      // A provisional admission row is durable before the native start, so the
      // admitted boundary may legitimately precede the worker incarnation;
      // every later boundary carries it.
      if (put.phase !== 'admitted' || put.workerIncarnation !== null) {
        expect(put.workerIncarnation).toBe(run.status.workerIncarnation);
      }
      expect(put.lookup.operation.operationId).toBe(run.operationId);
    }
    expect(frames.at(-1)!.lookup.operation.terminal).toBe('succeeded');
    // The journal names the artifact the operation produced.
    expect(text).toContain(stdoutReceipt(run.status).artifactId);
    // No power-loss durability is claimed, so no flush protocol is promised.
    expect(JSON.stringify(await b.capabilitiesResult())).not.toMatch(
      /durab|fsync/i,
    );
  });
});

// ---------------------------------------------------------------------------

describe('ART-04.1 quota reservation and disk-full behavior', () => {
  it('ART-04.1 reports the 2 GiB per-operation and 10 GiB per-installation defaults', async () => {
    const b = await broker();
    const caps = await b.capabilitiesResult();
    expect(caps.limits.artifacts.perOperationBytes).toBe(2_147_483_648);
    expect(caps.limits.artifacts.perInstallationBytes).toBe(10_737_418_240);
    expect(storeDiagnostics(b).quotaLimit).toBe(10_737_418_240);
  });

  it('ART-04.1 expected failure: concurrent writers reserve one installation quota atomically', async () => {
    const quota = 300_000;
    const b = await broker({
      limits: limitsWith((limits) => {
        limits.artifacts.perInstallationBytes = quota;
      }),
    });
    const each = 250_000;
    // One session owns all three writers.
    await b.session();
    const started = await Promise.all(
      [0, 1, 2].map(() => start(b, nodeSpec(payloadScript(each)))),
    );
    const finals = await Promise.all(
      started.map((entry) =>
        waitStatus(b, entry.operationId, settled, 'quota writer settled'),
      ),
    );
    const retained = finals.map((entry) => entry.streams[0]!.counters.retained);
    // The ledger never admits more than the installation quota.
    expect(retained.reduce((sum, value) => sum + value, 0)).toBeLessThanOrEqual(
      quota,
    );
    expect(storeDiagnostics(b).quotaUsed).toBeLessThanOrEqual(quota);
    const complete = finals.filter((entry) => entry.terminal === 'succeeded');
    const refused = finals.filter((entry) => entry.terminal !== 'succeeded');
    expect(complete.length).toBeLessThanOrEqual(1);
    expect(refused.length).toBeGreaterThanOrEqual(2);
    for (const entry of refused) {
      expect(entry.terminalCause).toMatchObject({
        kind: 'resource',
        error: { code: 'ARTIFACT_QUOTA_EXCEEDED' },
      });
      // No final-success record exists for a refused writer.
      expect(entry.streams[0]!.artifact?.state ?? null).not.toBe('complete');
    }
    // Every byte charged is a byte retained on disk.
    const listedNow = (await listed(b)).artifacts;
    const charged = listedNow.reduce(
      (sum, entry) => sum + entry.byteRange.end,
      0,
    );
    expect(charged).toBeLessThanOrEqual(quota);
  });
});

// ---------------------------------------------------------------------------

describe('ART-05.1 user sinks are sacred', () => {
  it('ART-05.1 never overwrites an existing destination without an explicit option', async () => {
    const b = await broker();
    const tee = path.join(b.root, 'existing-tee.bin');
    fs.writeFileSync(tee, 'user-owned-tee');
    const teeHash = sha256(fs.readFileSync(tee));
    const teeRun = await b.call('io_run', {
      session: await b.session(),
      requestId: b.requestId(),
      spec: nodeSpec(payloadScript(1000), {
        tee: [{ sink: 'file', path: tee }],
      }),
      waitMs: 200,
    });
    if (teeRun.ok) {
      const operationId = (
        teeRun.result as { operation: { operationId: string } }
      ).operation.operationId;
      const final = await waitStatus(b, operationId, settled, 'tee settled');
      expect(final.terminal).not.toBe('succeeded');
    }
    expect(sha256(fs.readFileSync(tee))).toBe(teeHash);

    const run = await runToEnd(b, nodeSpec(payloadScript(20_000)));
    const receipt = stdoutReceipt(run.status);
    const destination = path.join(b.root, 'existing-export.bin');
    fs.writeFileSync(destination, 'user-owned-export');
    const destinationHash = sha256(fs.readFileSync(destination));
    const refused = await b.refused('io_artifact_export', {
      receipt: receipt.receiptId,
      destination,
    });
    expect(refused.code).toBe('FILE_EXISTS');
    expect(sha256(fs.readFileSync(destination))).toBe(destinationHash);
    const replaced = await b.ok<{ bytes: number }>('io_artifact_export', {
      receipt: receipt.receiptId,
      destination,
      overwrite: true,
    });
    expect(replaced.bytes).toBe(20_000);
    expect(fs.readFileSync(destination).equals(payload(20_000))).toBe(true);
  });

  it('ART-05.1 release and expiry delete only resolved managed paths and never a user sink', async () => {
    const b = await broker();
    const tee = path.join(b.root, 'kept-tee.bin');
    const run = await runToEnd(
      b,
      nodeSpec(payloadScript(20_000), { tee: [{ sink: 'file', path: tee }] }),
    );
    const receipt = stdoutReceipt(run.status);
    const exported = path.join(b.root, 'kept-export.bin');
    await b.ok('io_artifact_export', {
      receipt: receipt.receiptId,
      destination: exported,
    });
    const userFiles = [tee, exported].map((file) => ({
      file,
      hash: sha256(fs.readFileSync(file)),
    }));
    const beforeRelease = new Set(fs.readdirSync(b.artifactsDirectory()));
    await b.ok('io_artifact_release', { receipt: receipt.receiptId });
    const afterRelease = new Set(fs.readdirSync(b.artifactsDirectory()));
    const deleted = [...beforeRelease].filter(
      (name) => !afterRelease.has(name),
    );
    // Every deleted path is one of this artifact's managed files.
    expect(deleted.length).toBeGreaterThan(0);
    for (const name of deleted)
      expect(name.startsWith(receipt.artifactId)).toBe(true);
    for (const entry of userFiles)
      expect(sha256(fs.readFileSync(entry.file))).toBe(entry.hash);

    // Expiry of a second artifact leaves the user sinks too.
    const second = await runToEnd(b, nodeSpec(payloadScript(20_000)));
    const secondReceipt = stdoutReceipt(second.status);
    await b.holdAt(secondReceipt.retentionDeadline! + 1);
    await b.refused('io_artifact_read', {
      receipt: secondReceipt.receiptId,
      maxBytes: 16,
      decoder: 'utf-8',
    });
    b.release();
    const reopened = await restart(b);
    expect(await reopened.retryTimestamp()).toBeGreaterThan(
      secondReceipt.retentionDeadline!,
    );
    for (const entry of userFiles)
      expect(sha256(fs.readFileSync(entry.file))).toBe(entry.hash);
  });

  it('ART-05.1 cleanup does not follow a swapped symlink or junction into unrelated data', async () => {
    const b = await broker();
    const first = stdoutReceipt(
      (await runToEnd(b, nodeSpec(payloadScript(20_000)))).status,
    );
    const second = stdoutReceipt(
      (await runToEnd(b, nodeSpec(payloadScript(20_000)))).status,
    );
    const outside = scratchRoot(b.root, 'io-art-outside-');

    // A data file swapped for a symbolic link to an unrelated file.
    const victim = path.join(outside, 'victim.bin');
    fs.writeFileSync(victim, 'unrelated-user-data');
    const firstData = path.join(
      b.artifactsDirectory(),
      `${first.artifactId}.bin`,
    );
    fs.rmSync(firstData);
    fs.symlinkSync(victim, firstData, 'file');
    await b.call('io_artifact_release', { receipt: first.receiptId });
    expect(fs.readFileSync(victim, 'utf8')).toBe('unrelated-user-data');

    // The managed directory swapped for a junction to unrelated data.
    const decoyDirectory = path.join(outside, 'decoy');
    fs.mkdirSync(decoyDirectory);
    const decoy = path.join(decoyDirectory, `${second.artifactId}.bin`);
    fs.writeFileSync(decoy, 'unrelated-decoy-data');
    fs.copyFileSync(
      path.join(b.artifactsDirectory(), `${second.artifactId}.manifest.json`),
      path.join(decoyDirectory, `${second.artifactId}.manifest.json`),
    );
    const managed = b.artifactsDirectory();
    const moved = `${managed}.moved`;
    fs.renameSync(managed, moved);
    fs.symlinkSync(decoyDirectory, managed, 'junction');
    try {
      await b.call('io_artifact_release', { receipt: second.receiptId });
      expect(fs.readFileSync(decoy, 'utf8')).toBe('unrelated-decoy-data');
    } finally {
      fs.rmSync(managed);
      fs.renameSync(moved, managed);
    }
  });
});

// ---------------------------------------------------------------------------

describe('ART-06.1 retention, read pins, export, and rollback catalog', () => {
  it('ART-06.1 computes the deadline once as max(terminal, finalized, reconciled) + 24 h, excluding null anchors', async () => {
    let b = await broker();
    const run = await runToEnd(b, nodeSpec(payloadScript(20_000)));
    const receipt = stdoutReceipt(run.status);
    const manifest = b.manifest(receipt.artifactId);
    const anchors = [
      manifest['operationTerminalAt'],
      manifest['finalizedAt'],
      manifest['reconciledAt'],
    ].filter((value): value is number => typeof value === 'number');
    expect(anchors.length).toBeGreaterThan(0);
    expect(manifest['reconciledAt']).toBeNull();
    expect(manifest['retentionDeadline']).toBe(Math.max(...anchors) + DAY);
    expect(receipt.retentionDeadline).toBe(manifest['retentionDeadline']);
    expect(receipt.expiresAt).toBe(
      new Date(receipt.retentionDeadline!).toISOString(),
    );
    // Set exactly once: a restart neither recomputes nor moves it.
    b = await restart(b);
    expect(b.manifest(receipt.artifactId)['retentionDeadline']).toBe(
      receipt.retentionDeadline,
    );
    const view = await b.ok<{ artifact: ArtifactReceipt }>('io_artifact', {
      receipt: receipt.receiptId,
    });
    expect(view.artifact.retentionDeadline).toBe(receipt.retentionDeadline);
  });

  it('ART-06.1 a live owner keeps the deadline unresolved, and early EOF cannot start expiry', async () => {
    const b = await broker();
    const total = 20_000;
    const started = await start(
      b,
      earlyEofSpec(total, { deadlineMs: 2 * DAY }),
    );
    const early = await waitEarlyEof(b, started.operationId, total);
    // While the owner is live no deadline is guessed: either no receipt exists
    // yet, or the one shown is unresolved.
    expect(early.terminal).toBeNull();
    const liveReceipt = early.streams[0]!.artifact;
    if (liveReceipt !== null) {
      expect(liveReceipt.retentionDeadline).toBeNull();
      expect(liveReceipt.expiresAt).toBeNull();
    }
    expect(
      byOperation((await listed(b)).artifacts, started.operationId)
        ?.retentionDeadline ?? null,
    ).toBeNull();

    // A day and more after the early EOF the owner is still live, so the bytes
    // stay readable.
    await b.advanceTo((await b.retryTimestamp()) + DAY + 3_600_000);
    expect((await status(b, started.operationId)).terminal).toBeNull();
    expect(
      (await readStream(b, started.operationId)).equals(eofPayload(total)),
    ).toBe(true);

    await b.ok('io_cancel', {
      session: await b.session(),
      operation: started.operationId,
    });
    const final = await waitStatus(
      b,
      started.operationId,
      anchoredReceipt,
      'owner terminal resolves the deadline',
    );
    const resolved = stdoutReceipt(final);
    const manifest = b.manifest(resolved.artifactId);
    expect(manifest['operationTerminalAt']).not.toBeNull();
    expect(resolved.retentionDeadline).toBe(
      Math.max(
        manifest['operationTerminalAt'] as number,
        manifest['finalizedAt'] as number,
      ) + DAY,
    );
    expect(
      (await readArtifact(b, resolved.receiptId)).bytes.equals(
        eofPayload(total),
      ),
    ).toBe(true);
  });

  it('ART-06.1 a multi-page read spanning expiry completes under its pin or returns an explicit expiry result', async () => {
    const b = await broker();
    const total = 100_000;
    const receipt = stdoutReceipt(
      (await runToEnd(b, nodeSpec(payloadScript(total)))).status,
    );
    const deadline = receipt.retentionDeadline!;
    expect((await b.capabilitiesResult()).limits.artifacts.readPinMs).toBe(
      300_000,
    );
    await b.holdAt(deadline - 1_000);
    const first = await b.ok<{ data: string; cursor: number }>(
      'io_artifact_read',
      {
        receipt: receipt.receiptId,
        cursor: 0,
        maxBytes: 40_000,
        decoder: 'bytes',
      },
    );
    expect(
      Buffer.from(first.data, 'base64').equals(
        payload(total).subarray(0, 40_000),
      ),
    ).toBe(true);
    const pinned = await b.ok<{ artifact: ArtifactReceipt }>('io_artifact', {
      receipt: receipt.receiptId,
    });
    expect(pinned.artifact.pinnedUntil).not.toBeNull();
    expect(Date.parse(pinned.artifact.pinnedUntil!)).toBeLessThanOrEqual(
      deadline - 1_000 + 300_000,
    );

    await b.holdAt(deadline + 1_000);
    const second = await b.call<{ data: string; cursor: number }>(
      'io_artifact_read',
      {
        receipt: receipt.receiptId,
        cursor: first.cursor,
        maxBytes: 40_000,
        decoder: 'bytes',
      },
    );
    if (second.ok) {
      expect(
        Buffer.from(second.result.data, 'base64').equals(
          payload(total).subarray(first.cursor, second.result.cursor),
        ),
      ).toBe(true);
    } else {
      expect(second.error.code).toBe('ARTIFACT_EXPIRED');
    }
    // Beyond the bounded pin, expiry always wins.
    await b.holdAt(deadline + 600_000);
    const late = await b.refused('io_artifact_read', {
      receipt: receipt.receiptId,
      cursor: first.cursor,
      maxBytes: 40_000,
      decoder: 'bytes',
    });
    expect(late.code).toBe('ARTIFACT_EXPIRED');
  });

  it('ART-06.1 explicit export copies to a user sink that outlives retention', async () => {
    const b = await broker();
    const receipt = stdoutReceipt(
      (await runToEnd(b, nodeSpec(payloadScript(50_000)))).status,
    );
    const destination = path.join(b.root, 'exported.bin');
    const exported = await b.ok<{
      bytes: number;
      digest: { algorithm: string; hex: string } | null;
    }>('io_artifact_export', {
      receipt: receipt.receiptId,
      destination,
      digest: 'sha-256',
    });
    const expectedHash = sha256(payload(50_000));
    expect(exported.bytes).toBe(50_000);
    expect(exported.digest).toEqual({
      algorithm: 'sha-256',
      hex: expectedHash,
    });
    expect(sha256(fs.readFileSync(destination))).toBe(expectedHash);
    await b.holdAt(receipt.retentionDeadline! + 1);
    const expired = await b.refused('io_artifact_read', {
      receipt: receipt.receiptId,
      maxBytes: 16,
      decoder: 'utf-8',
    });
    expect(expired.code).toBe('ARTIFACT_EXPIRED');
    expect(sha256(fs.readFileSync(destination))).toBe(expectedHash);
  });

  it('ART-06.1 releases an uncertain artifact one way, removing data and keeping the audit receipt', async () => {
    let b = await broker();
    const run = await runToEnd(b, nodeSpec(payloadScript(20_000)));
    const receipt = stdoutReceipt(run.status);
    const root = b.root;
    const state = b.stateDirectory;
    await stopBroker(b);
    fs.truncateSync(
      path.join(state, 'artifacts', `${receipt.artifactId}.bin`),
      500,
    );
    b = await broker({ root, stateDirectory: state });
    const uncertain = byOperation(
      (await listed(b)).artifacts,
      run.operationId,
    )!;
    expect(uncertain.state).toBe('uncertain');

    const released = await b.ok<{ state: string; releasedAt: string }>(
      'io_artifact_release',
      { receipt: receipt.receiptId },
    );
    expect(released.state).toBe('released');
    expect(
      fs.existsSync(path.join(state, 'artifacts', `${receipt.artifactId}.bin`)),
    ).toBe(false);
    const refused = await b.refused('io_artifact_read', {
      receipt: receipt.receiptId,
      maxBytes: 16,
      decoder: 'utf-8',
    });
    expect(refused.code).toBe('ARTIFACT_RELEASED');
    b = await restart(b);
    const audit = byOperation((await listed(b)).artifacts, run.operationId)!;
    expect(audit.state).toBe('released');
    expect(audit.releasedAt).toBe(released.releasedAt);
    expect(audit.origin).toEqual(receipt.origin);
  });

  it('ART-06.1 a standalone read-only catalog and export command reads the manifests after rollback [D11]', async () => {
    const b = await broker();
    const receipt = stdoutReceipt(
      (await runToEnd(b, nodeSpec(payloadScript(20_000)))).status,
    );
    const state = b.stateDirectory;
    await stopBroker(b);
    brokers.push(b);
    // With the experimental registration rolled back, no broker runs. The
    // experimental entry point must still list the receipt.
    const packageRoot = fileURLToPath(new URL('../../', import.meta.url));
    const listedOut = spawnSync(
      process.execPath,
      [
        '--import',
        'tsx',
        path.join(packageRoot, 'src', 'experimental.ts'),
        'artifact',
        'list',
        '--state-dir',
        state,
        '--json',
      ],
      {
        cwd: packageRoot,
        encoding: 'utf8',
        timeout: 60_000,
        windowsHide: true,
        stdio: ['ignore', 'pipe', 'pipe'],
        env: { ...process.env, NODE_REPL_IO_STATE_DIR: state },
      },
    );
    expect(listedOut.status).toBe(0);
    expect(listedOut.stdout).toContain(receipt.receiptId);
  });
});

// ---------------------------------------------------------------------------

describe('ART-07.1 pagination and post-retention reclamation', () => {
  it('ART-07.1 artifact cursors stay stable while live and never read deleted data', async () => {
    const b = await broker();
    const total = 90_000;
    const receipt = stdoutReceipt(
      (await runToEnd(b, nodeSpec(payloadScript(total)))).status,
    );
    const page = (cursor: number) =>
      b.ok<{ data: string; cursor: number }>('io_artifact_read', {
        receipt: receipt.receiptId,
        cursor,
        maxBytes: 30_000,
        decoder: 'bytes',
      });
    const first = await page(0);
    const second = await page(first.cursor);
    expect(await page(0)).toMatchObject({
      data: first.data,
      cursor: first.cursor,
    });
    expect(await page(first.cursor)).toMatchObject({
      data: second.data,
      cursor: second.cursor,
    });
    // A reset does not move a record that never depended on a generation.
    await b.ok('js_reset', {
      session: await b.session(),
      requestId: b.requestId(),
    });
    expect(await page(first.cursor)).toMatchObject({
      data: second.data,
      cursor: second.cursor,
    });
    await b.ok('io_artifact_release', { receipt: receipt.receiptId });
    const after = await b.refused('io_artifact_read', {
      receipt: receipt.receiptId,
      cursor: second.cursor,
      maxBytes: 30_000,
      decoder: 'bytes',
    });
    expect(after.code).toBe('ARTIFACT_RELEASED');
  });

  it('ART-07.1 inventory pages are stable and complete', async () => {
    const b = await broker({
      limits: limitsWith((limits) => {
        limits.records.paginationMax = 2;
      }),
    });
    const receipts: string[] = [];
    for (let index = 0; index < 5; index++)
      receipts.push(
        stdoutReceipt(
          (await runToEnd(b, nodeSpec(payloadScript(9_000)))).status,
        ).receiptId,
      );
    const seen: string[] = [];
    let cursor: string | null = null;
    let pages = 0;
    do {
      const pageResult: {
        artifacts: ArtifactReceipt[];
        nextCursor: string | null;
      } = await b.ok('io_artifact_list', cursor === null ? {} : { cursor });
      expect(pageResult.artifacts.length).toBeLessThanOrEqual(2);
      seen.push(...pageResult.artifacts.map((entry) => entry.receiptId));
      cursor = pageResult.nextCursor;
      pages += 1;
    } while (cursor !== null && pages < 10);
    expect(new Set(seen).size).toBe(seen.length);
    expect([...seen].sort()).toEqual([...receipts].sort());
  });

  it('ART-07.1 after retention settles orphan artifacts, records and handles return to baseline and no user sink is removed', async () => {
    const b = await broker();
    const baseline = storeDiagnostics(b);
    const baselineFiles = fs.existsSync(b.artifactsDirectory())
      ? fs.readdirSync(b.artifactsDirectory()).length
      : 0;
    const tee = path.join(b.root, 'reclaim-tee.bin');
    const run = await runToEnd(
      b,
      nodeSpec(payloadScript(30_000), { tee: [{ sink: 'file', path: tee }] }),
    );
    const receipt = stdoutReceipt(run.status);
    const teeHash = sha256(fs.readFileSync(tee));
    expect(storeDiagnostics(b).quotaUsed).toBeGreaterThan(baseline.quotaUsed);

    await b.holdAt(receipt.retentionDeadline! + 1);
    b.release();
    const settledAt = Date.now() + 30_000;
    let current = storeDiagnostics(b);
    while (current.quotaUsed !== baseline.quotaUsed && Date.now() < settledAt) {
      await pause(50);
      current = storeDiagnostics(b);
    }
    expect(current.quotaUsed).toBe(baseline.quotaUsed);
    expect(current.orphanEvidence).toBe(baseline.orphanEvidence);
    const remaining = fs
      .readdirSync(b.artifactsDirectory())
      .filter(
        (name) =>
          name.startsWith(receipt.artifactId) &&
          !name.endsWith('.manifest.json'),
      );
    expect(remaining).toEqual([]);
    expect(fs.readdirSync(b.artifactsDirectory()).length).toBeLessThanOrEqual(
      baselineFiles + 1,
    );
    expect(sha256(fs.readFileSync(tee))).toBe(teeHash);
  });
});

// ---------------------------------------------------------------------------

describe('ART-08.1 orphan and partial reconciliation at startup', () => {
  it('ART-08.1 keeps finalized partial records, downgrades short data and never upgrades completeness', async () => {
    let b = await broker();
    const partialRun = await runToEnd(b, nodeSpec(payloadScript(12_000)));
    const shortRun = await runToEnd(b, nodeSpec(payloadScript(12_000)));
    const partial = stdoutReceipt(partialRun.status);
    const short = stdoutReceipt(shortRun.status);
    const root = b.root;
    const state = b.stateDirectory;
    await stopBroker(b);
    const manifestPath = path.join(
      state,
      'artifacts',
      `${partial.artifactId}.manifest.json`,
    );
    const manifest = JSON.parse(
      fs.readFileSync(manifestPath, 'utf8'),
    ) as Record<string, unknown>;
    fs.writeFileSync(
      manifestPath,
      JSON.stringify({ ...manifest, state: 'partial' }),
    );
    fs.truncateSync(
      path.join(state, 'artifacts', `${short.artifactId}.bin`),
      100,
    );

    b = await broker({ root, stateDirectory: state });
    const after = (await listed(b)).artifacts;
    const kept = byOperation(after, partialRun.operationId)!;
    expect(kept.state).toBe('partial');
    expect(kept.retentionDeadline).toBe(partial.retentionDeadline);
    const downgraded = byOperation(after, shortRun.operationId)!;
    expect(downgraded.state).toBe('uncertain');
    expect(downgraded.byteRange).toEqual({ start: 0, end: 100 });
    // The deadline was already resolved; reconciliation does not move it.
    expect(downgraded.retentionDeadline).toBe(short.retentionDeadline);
    const reconciled = b.manifest(short.artifactId);
    expect(reconciled['reconciledAt']).not.toBeNull();
    expect(reconciled['origin']).toEqual(short.origin);
    // A second restart still does not upgrade either record.
    b = await restart(b);
    const again = (await listed(b)).artifacts;
    expect(byOperation(again, partialRun.operationId)!.state).toBe('partial');
    expect(byOperation(again, shortRun.operationId)!.state).toBe('uncertain');
  });

  it('ART-08.1 reports an unknown manifest version explicitly and preserves its data', async () => {
    let b = await broker();
    const run = await runToEnd(b, nodeSpec(payloadScript(12_000)));
    const receipt = stdoutReceipt(run.status);
    const root = b.root;
    const state = b.stateDirectory;
    await stopBroker(b);
    const manifestPath = path.join(
      state,
      'artifacts',
      `${receipt.artifactId}.manifest.json`,
    );
    const manifest = JSON.parse(
      fs.readFileSync(manifestPath, 'utf8'),
    ) as Record<string, unknown>;
    fs.writeFileSync(
      manifestPath,
      JSON.stringify({ ...manifest, schemaVersion: 2 }),
    );

    b = await broker({ root, stateDirectory: state });
    const diagnostics = storeDiagnostics(b);
    expect(
      diagnostics.quarantined.some((entry) =>
        entry.includes(receipt.artifactId),
      ),
    ).toBe(true);
    expect(
      diagnostics.recoveryWarnings.some(
        (entry) => entry.includes(receipt.artifactId) && /version/i.test(entry),
      ),
    ).toBe(true);
    // The newer version is never guessed at: it is not served as current.
    const read = await b.call('io_artifact_read', {
      receipt: receipt.receiptId,
      maxBytes: 16,
      decoder: 'utf-8',
    });
    expect(read.ok).toBe(false);
    expect(
      fs.existsSync(path.join(state, 'artifacts', `${receipt.artifactId}.bin`)),
    ).toBe(true);
    expect(fs.existsSync(manifestPath)).toBe(true);
  });

  it('ART-08.1 reconciles orphan final files and partial data into discoverable records with a resolved anchor', async () => {
    let b = await broker();
    const finalRun = await runToEnd(b, nodeSpec(payloadScript(12_000)));
    const finalReceipt = stdoutReceipt(finalRun.status);
    const live = await start(
      b,
      nodeSpec(`${payloadScript(20_000)};setTimeout(()=>{},120000)`),
    );
    await waitStatus(
      b,
      live.operationId,
      (value) => (stdoutOf(value)?.counters.retained ?? 0) >= 20_000,
      'partial data spooled',
    );
    const root = scratchRoot(b.root, 'io-art-orphan-');
    const state = path.join(root, 'state');
    crashSnapshot(b.stateDirectory, state);
    await b.ok('io_cancel', {
      session: await b.session(),
      operation: live.operationId,
    });
    // The final data file loses its manifest, as after a crash at that step.
    fs.rmSync(
      path.join(state, 'artifacts', `${finalReceipt.artifactId}.manifest.json`),
    );

    const before = Date.now();
    b = await broker({ root, stateDirectory: state });
    const after = (await listed(b)).artifacts;
    const orphanFinal = byOperation(after, finalRun.operationId);
    const orphanPartial = byOperation(after, live.operationId);
    expect(orphanFinal?.state).toBe('uncertain');
    expect(['partial', 'uncertain']).toContain(orphanPartial?.state);
    for (const entry of [orphanFinal!, orphanPartial!]) {
      const manifest = b.manifest(entry.artifactId);
      const reconciledAt = manifest['reconciledAt'] as number;
      expect(reconciledAt).toBeGreaterThanOrEqual(before - 1);
      const anchors = [
        manifest['operationTerminalAt'],
        manifest['finalizedAt'],
        reconciledAt,
      ].filter((value): value is number => typeof value === 'number');
      expect(entry.retentionDeadline).toBe(Math.max(...anchors) + DAY);
    }
  });
});

// ---------------------------------------------------------------------------

describe('ART-09.1 file sources, sinks, copy, and hash', () => {
  function bulk(bytes: number): Buffer {
    const out = Buffer.alloc(bytes);
    for (let index = 0; index < bytes; index++)
      out[index] = (index * 31 + (index >> 10)) & 0xff;
    return out;
  }

  it('ART-09.1 copies file to file byte-exactly by operation handle with matching digests and no bulk JSON', async () => {
    const b = await broker();
    const source = path.join(b.root, 'copy-source.bin');
    const sink = path.join(b.root, 'copy-sink.bin');
    const data = bulk(1_048_576 + 17);
    fs.writeFileSync(source, data);
    const requestId = b.requestId();
    const reply = await b.client.callTool({
      name: 'io_run',
      arguments: {
        session: await b.session(),
        requestId,
        spec: {
          kind: 'copy',
          source: { path: source },
          sink: { path: sink },
          hash: 'sha-256',
        },
        waitMs: 200,
      },
    });
    // No bulk payload travels in JSON or base64.
    expect(JSON.stringify(reply).length).toBeLessThan(64 * 1024);
    expect(JSON.stringify(reply)).not.toContain(
      data.subarray(0, 48).toString('base64'),
    );
    const envelope = reply.structuredContent as {
      ok: boolean;
      result: { operation: { operationId: string } };
    };
    expect(envelope.ok).toBe(true);
    const operationId = envelope.result.operation.operationId;
    const final = await waitStatus(b, operationId, settled, 'copy settled');
    expect(final.terminal).toBe('succeeded');
    const digest = sha256(data);
    expect(final.copyResult).toMatchObject({
      bytes: data.length,
      digest: { algorithm: 'sha-256', hex: digest },
    });
    expect(sha256(fs.readFileSync(sink))).toBe(digest);
    const lookup = await b.ok<{
      lookupKind: string;
      operation: OperationStatus;
    }>('io_lookup', { requestId });
    expect(lookup.lookupKind).toBe('operation');
    expect(lookup.operation.operationId).toBe(operationId);
  });

  it('ART-09.1 refuses an existing destination without an explicit overwrite and accepts one with it', async () => {
    const b = await broker();
    const source = path.join(b.root, 'overwrite-source.bin');
    const sink = path.join(b.root, 'overwrite-sink.bin');
    const data = bulk(4096);
    fs.writeFileSync(source, data);
    fs.writeFileSync(sink, 'user-owned');
    const session = await b.session();
    const refusedReply = await b.call<{ operation: { operationId: string } }>(
      'io_run',
      {
        session,
        requestId: b.requestId(),
        spec: { kind: 'copy', source: { path: source }, sink: { path: sink } },
        waitMs: 200,
      },
    );
    if (refusedReply.ok) {
      const final = await waitStatus(
        b,
        refusedReply.result.operation.operationId,
        settled,
        'refused copy settled',
      );
      expect(final.terminal).not.toBe('succeeded');
    }
    expect(fs.readFileSync(sink, 'utf8')).toBe('user-owned');
    const accepted = await b.ok<{ operation: { operationId: string } }>(
      'io_run',
      {
        session,
        requestId: b.requestId(),
        spec: {
          kind: 'copy',
          source: { path: source },
          sink: { path: sink, overwrite: true },
          hash: 'sha-256',
        },
        waitMs: 200,
      },
    );
    const final = await waitStatus(
      b,
      accepted.operation.operationId,
      settled,
      'overwrite copy settled',
    );
    expect(final.terminal).toBe('succeeded');
    expect(fs.readFileSync(sink).equals(data)).toBe(true);
  });

  it('ART-09.1 a copy whose reply is lost is recovered by request ID and never repeated', async () => {
    const b = await broker();
    const source = path.join(b.root, 'lost-source.bin');
    const sink = path.join(b.root, 'lost-sink.bin');
    const data = bulk(262_144);
    fs.writeFileSync(source, data);
    const session = await b.session();
    const requestId = b.requestId();
    const spec = {
      kind: 'copy',
      source: { path: source },
      sink: { path: sink },
      hash: 'sha-256',
    };
    type EdgeTransport = {
      onmessage?: (message: unknown, extra?: unknown) => void;
    };
    const transport = (b.client as unknown as { transport: EdgeTransport })
      .transport;
    const original = transport.onmessage;
    let dropNext = true;
    transport.onmessage = (message: unknown, extra?: unknown) => {
      const isReply =
        typeof message === 'object' &&
        message !== null &&
        !('method' in message) &&
        typeof (message as { id?: unknown }).id === 'number';
      if (dropNext && isReply) {
        dropNext = false;
        return;
      }
      original?.(message, extra);
    };
    const lost = await Promise.race([
      b.call('io_run', { session, requestId, spec, waitMs: 200 }),
      pause(1_500).then(() => 'lost'),
    ]);
    transport.onmessage = original;
    expect(lost).toBe('lost');

    const lookup = await b.ok<{
      lookupKind: string;
      operation: OperationStatus;
    }>('io_lookup', { requestId });
    expect(lookup.lookupKind).toBe('operation');
    const operationId = lookup.operation.operationId;
    const final = await waitStatus(
      b,
      operationId,
      settled,
      'lost copy settled',
    );
    expect(final.terminal).toBe('succeeded');
    const stat = fs.statSync(sink);
    const retried = await b.ok<{ operation: { operationId: string } }>(
      'io_run',
      {
        session,
        requestId,
        spec,
        waitMs: 200,
      },
    );
    expect(retried.operation.operationId).toBe(operationId);
    await pause(200);
    expect(fs.statSync(sink).mtimeMs).toBe(stat.mtimeMs);
    expect(sha256(fs.readFileSync(sink))).toBe(sha256(data));
  });
});

// ---------------------------------------------------------------------------

describe('ART-10.1 whole-prefix capture default and early-EOF expiry', () => {
  it('ART-10.1 captures the whole stream from byte zero by default once the preview budget is exceeded', async () => {
    const b = await broker();
    const total = 60_000;
    const started = await start(b, nodeSpec(payloadScript(total)));
    const final = await waitStatus(
      b,
      started.operationId,
      (value) =>
        anchored(value) && (stdoutOf(value)?.artifact ?? null) !== null,
      'default capture settled',
    );
    const stream = final.streams[0]!;
    expect(stream.disposition).toBe('complete');
    expect(stream.gaps).toBeNull();
    const receipt = stream.artifact!;
    expect(receipt.state).toBe('complete');
    expect(receipt.byteRange).toEqual({ start: 0, end: total });
    const read = await readArtifact(b, receipt.receiptId);
    expect(sha256(read.bytes.subarray(0, 8192))).toBe(
      sha256(payload(total).subarray(0, 8192)),
    );
    expect(read.bytes.equals(payload(total))).toBe(true);
    const manifest = b.manifest(receipt.artifactId);
    expect(manifest['finalizedAt']).not.toBeNull();
    expect(manifest['operationTerminalAt']).not.toBeNull();
    expect(receipt.retentionDeadline).toBe(
      Math.max(
        manifest['operationTerminalAt'] as number,
        manifest['finalizedAt'] as number,
      ) + DAY,
    );
  });

  it('ART-10.1 declares preview-only and discard modes with gaps and disposition, never as complete artifacts', async () => {
    const b = await broker();
    const before = (await listed(b)).artifacts.length;
    const preview = await runToEnd(
      b,
      nodeSpec(payloadScript(5_000), { capture: 'preview', previewBytes: 100 }),
    );
    const previewStream = preview.status.streams[0]!;
    expect(previewStream.disposition).toBe('preview-truncated');
    expect(previewStream.outputComplete).toBe(false);
    expect(previewStream.artifact).toBeNull();
    expect(previewStream.gaps?.ranges).toEqual([
      {
        streamNumber: 1,
        direction: 'out',
        start: 100,
        end: 5_000,
        cause: 'lossy-preview',
      },
    ]);
    expect(previewStream.counters).toMatchObject({
      retained: 100,
      discarded: 4_900,
    });

    const discard = await runToEnd(
      b,
      nodeSpec(payloadScript(5_000), { capture: 'discard' }),
    );
    const discardStream = discard.status.streams[0]!;
    expect(discardStream.disposition).toBe('discarded');
    // Never a complete artifact, but every accepted byte was handled by the
    // discard request: outputComplete speaks about the required sink, not
    // retention.
    expect(discardStream.outputComplete).toBe(true);
    expect(discardStream.artifact).toBeNull();
    expect(discardStream.counters).toMatchObject({
      accepted: 5_000,
      retained: 0,
      discarded: 5_000,
    });
    // A discard capture whose required sink is a tee reports completion once
    // the tee drained, with the exact bytes in the user sink.
    const discardTee = path.join(b.root, 'discard-tee.bin');
    const teed = await runToEnd(
      b,
      nodeSpec(payloadScript(5_000), {
        capture: 'discard',
        tee: [{ sink: 'file', path: discardTee }],
      }),
    );
    const teedStream = teed.status.streams[0]!;
    expect(teedStream.disposition).toBe('discarded');
    expect(teedStream.outputComplete).toBe(true);
    expect(teedStream.artifact).toBeNull();
    expect(fs.readFileSync(discardTee).equals(payload(5_000))).toBe(true);
    expect((await listed(b)).artifacts.length).toBe(before);
  });

  it('ART-10.1 an early stdout EOF while the operation runs keeps output readable, pinned and charged', async () => {
    const b = await broker();
    const total = 25_000;
    const started = await start(
      b,
      earlyEofSpec(total, { deadlineMs: 2 * DAY }),
    );
    const early = await waitEarlyEof(b, started.operationId, total);
    expect(early.terminal).toBeNull();
    expect(early.streams[0]!.disposition).toBe('complete');
    const charged = storeDiagnostics(b).quotaUsed;
    expect(charged).toBeGreaterThanOrEqual(total);
    await b.advanceTo((await b.retryTimestamp()) + DAY + 3_600_000);
    expect((await status(b, started.operationId)).terminal).toBeNull();
    expect(
      (await readStream(b, started.operationId)).equals(eofPayload(total)),
    ).toBe(true);
    // Live accounting stays pinned: nothing was reclaimed during the day.
    expect(storeDiagnostics(b).quotaUsed).toBe(charged);
    await b.ok('io_cancel', {
      session: await b.session(),
      operation: started.operationId,
    });
  });
});

// ---------------------------------------------------------------------------

describe('ART-11.1 uncertain artifact release and reconciliation anchor', () => {
  it('ART-11.1 startup reconciliation anchors an orphan manifest with uncertain bytes, which then expires or is released normally', async () => {
    let b = await broker();
    const expiring = await runToEnd(b, nodeSpec(payloadScript(12_000)));
    const releasing = await runToEnd(b, nodeSpec(payloadScript(12_000)));
    const receipts = [expiring, releasing].map((run) =>
      stdoutReceipt(run.status),
    );
    const root = b.root;
    const state = b.stateDirectory;
    await stopBroker(b);
    // Both data files lose their manifests, as after a crash before
    // finalization.
    for (const receipt of receipts)
      fs.rmSync(
        path.join(state, 'artifacts', `${receipt.artifactId}.manifest.json`),
      );

    const before = Date.now();
    b = await broker({ root, stateDirectory: state });
    const after = (await listed(b)).artifacts;
    const orphans = [expiring, releasing].map(
      (run) => byOperation(after, run.operationId)!,
    );
    for (const [index, orphan] of orphans.entries()) {
      // Reconciliation never upgrades: the bytes stay uncertain.
      expect(orphan.state).toBe('uncertain');
      expect(orphan.origin).toEqual(receipts[index]!.origin);
      const manifest = b.manifest(orphan.artifactId);
      const reconciledAt = manifest['reconciledAt'] as number;
      expect(reconciledAt).toBeGreaterThanOrEqual(before - 1);
      const anchors = [
        manifest['operationTerminalAt'],
        manifest['finalizedAt'],
        reconciledAt,
      ].filter((value): value is number => typeof value === 'number');
      expect(orphan.retentionDeadline).toBe(Math.max(...anchors) + DAY);
      expect(orphan.expiresAt).toBe(
        new Date(orphan.retentionDeadline!).toISOString(),
      );
    }

    // Release is one way and keeps the audit receipt.
    const released = await b.ok<{ state: string; releasedAt: string }>(
      'io_artifact_release',
      { receipt: orphans[1]!.receiptId },
    );
    expect(released.state).toBe('released');
    expect(
      fs.existsSync(
        path.join(state, 'artifacts', `${orphans[1]!.artifactId}.bin`),
      ),
    ).toBe(false);

    // The never-finalized orphan expires on its anchor instead of staying
    // pinned.
    await b.holdAt(orphans[0]!.retentionDeadline! - 1);
    expect(
      (await readArtifact(b, orphans[0]!.receiptId)).bytes.equals(
        payload(12_000),
      ),
    ).toBe(true);
    await b.holdAt(orphans[0]!.retentionDeadline!);
    expect(
      (
        await b.refused('io_artifact_read', {
          receipt: orphans[0]!.receiptId,
          maxBytes: 8,
          decoder: 'utf-8',
        })
      ).code,
    ).toBe('ARTIFACT_EXPIRED');
    b.release();
    b = await restart(b);
    const audit = byOperation(
      (await listed(b)).artifacts,
      releasing.operationId,
    )!;
    expect(audit.state).toBe('released');
    expect(audit.releasedAt).toBe(released.releasedAt);
  });

  it('ART-11.1 an uncertain artifact expires on its anchor and its release is one way with an audit receipt', async () => {
    let b = await broker();
    const keep = await runToEnd(b, nodeSpec(payloadScript(12_000)));
    const drop = await runToEnd(b, nodeSpec(payloadScript(12_000)));
    const root = b.root;
    const state = b.stateDirectory;
    await stopBroker(b);
    for (const run of [keep, drop])
      fs.truncateSync(
        path.join(
          state,
          'artifacts',
          `${stdoutReceipt(run.status).artifactId}.bin`,
        ),
        300,
      );
    b = await broker({ root, stateDirectory: state });
    const keepReceipt = byOperation(
      (await listed(b)).artifacts,
      keep.operationId,
    )!;
    const dropReceipt = byOperation(
      (await listed(b)).artifacts,
      drop.operationId,
    )!;
    expect(keepReceipt.state).toBe('uncertain');
    expect(dropReceipt.state).toBe('uncertain');
    // The uncertain bytes stay readable as what they are, never as complete.
    const prefix = await readArtifact(b, keepReceipt.receiptId);
    expect(prefix.bytes.equals(payload(12_000).subarray(0, 300))).toBe(true);

    const released = await b.ok<{ state: string; releasedAt: string }>(
      'io_artifact_release',
      { receipt: dropReceipt.receiptId },
    );
    expect(released.state).toBe('released');
    expect(
      fs.existsSync(
        path.join(state, 'artifacts', `${dropReceipt.artifactId}.bin`),
      ),
    ).toBe(false);
    b = await restart(b);
    const audit = byOperation((await listed(b)).artifacts, drop.operationId)!;
    expect(audit.state).toBe('released');
    expect(audit.releasedAt).toBe(released.releasedAt);
    expect(
      (
        await b.refused('io_artifact_read', {
          receipt: dropReceipt.receiptId,
          maxBytes: 8,
          decoder: 'utf-8',
        })
      ).code,
    ).toBe('ARTIFACT_RELEASED');

    await b.holdAt(keepReceipt.retentionDeadline! + 1);
    expect(
      (
        await b.refused('io_artifact_read', {
          receipt: keepReceipt.receiptId,
          maxBytes: 8,
          decoder: 'utf-8',
        })
      ).code,
    ).toBe('ARTIFACT_EXPIRED');
  });

  it('ART-11.1 a pinned live artifact stays consistent through expiry time and release after its owner ends', async () => {
    let b = await broker();
    const total = 20_000;
    const started = await start(
      b,
      earlyEofSpec(total, { deadlineMs: 2 * DAY }),
    );
    const early = await waitEarlyEof(b, started.operationId, total);
    expect(early.terminal).toBeNull();
    // Pre-finalization fields stay null while the owner is live.
    const pre = early.streams[0]!.artifact;
    if (pre !== null) {
      expect(pre.retentionDeadline).toBeNull();
      expect(pre.expiresAt).toBeNull();
    }
    await b.advanceTo((await b.retryTimestamp()) + DAY + 60_000);
    expect(
      (await readStream(b, started.operationId)).equals(eofPayload(total)),
    ).toBe(true);
    await b.ok('io_cancel', {
      session: await b.session(),
      operation: started.operationId,
    });
    const final = await waitStatus(
      b,
      started.operationId,
      anchoredReceipt,
      'owner settled',
    );
    const receipt = stdoutReceipt(final);
    expect(receipt.retentionDeadline).not.toBeNull();
    const released = await b.ok<{ state: string; releasedAt: string }>(
      'io_artifact_release',
      { receipt: receipt.receiptId },
    );
    expect(released.state).toBe('released');
    expect(
      fs.existsSync(
        path.join(b.artifactsDirectory(), `${receipt.artifactId}.bin`),
      ),
    ).toBe(false);
    b = await restart(b);
    const audit = byOperation(
      (await listed(b)).artifacts,
      started.operationId,
    )!;
    expect(audit.state).toBe('released');
    expect(audit.releasedAt).toBe(released.releasedAt);
    expect(audit.retentionDeadline).toBe(receipt.retentionDeadline);
    expect(
      (
        await b.refused('io_artifact_read', {
          receipt: receipt.receiptId,
          maxBytes: 8,
          decoder: 'utf-8',
        })
      ).code,
    ).toBe('ARTIFACT_RELEASED');
  });
});

// ---------------------------------------------------------------------------
// TIME-02: line timestamp presentation and timing coverage.

const SUFFIX = /\[\d{2}:\d{2}:\d{2}\.\d{3}\] (?=\r\n|\n|\r)/g;

function withoutSuffixes(text: string): string {
  return text.replace(SUFFIX, '');
}

function suffixCount(text: string): number {
  return (text.match(SUFFIX) ?? []).length;
}

interface LinesPage {
  data: string;
  encoding: 'utf8' | 'base64';
  cursor: number;
  truncated: boolean;
  render: 'raw' | 'lines';
  renderedText: string | null;
  timingCoverage: {
    state: 'complete' | 'partial' | 'unavailable';
    reason: string | null;
    indexedThrough: number | null;
    retainedRecords: number;
    retainedBytes: number;
    residentBytes: number;
  };
}

async function readOnce(
  b: OutputBroker,
  operation: string,
  options: {
    cursor?: number;
    maxBytes?: number;
    decoder?: string;
    render?: 'raw' | 'lines';
  } = {},
): Promise<LinesPage> {
  return b.ok<LinesPage>('io_read', {
    session: await b.session(),
    selector: { operation, streamNumber: 1, direction: 'out' },
    cursor: options.cursor ?? 0,
    maxBytes: options.maxBytes ?? 65_536,
    decoder: options.decoder ?? 'utf-8',
    ...(options.render === undefined ? {} : { render: options.render }),
  });
}

/** Follows the returned cursor to the end of a settled stream. */
async function followLines(
  b: OutputBroker,
  operation: string,
  maxBytes: number,
  decoder = 'utf-8',
): Promise<{ pages: LinesPage[]; rendered: string; cursors: number[] }> {
  const pages: LinesPage[] = [];
  const cursors: number[] = [0];
  let cursor = 0;
  for (let index = 0; index < 10_000; index++) {
    const page = await readOnce(b, operation, {
      cursor,
      maxBytes,
      decoder,
      render: 'lines',
    });
    pages.push(page);
    if (!page.truncated) break;
    // A nonterminal page with decodable source available must advance.
    expect(page.cursor, `page ${index} made no progress`).toBeGreaterThan(
      cursor,
    );
    cursor = page.cursor;
    cursors.push(cursor);
  }
  return {
    pages,
    rendered: pages.map((page) => page.renderedText ?? '').join(''),
    cursors,
  };
}

/** A child that writes each chunk as its own batch, pausing between them. */
function chunkedScript(chunks: readonly string[], encoding = 'utf8'): string {
  return `const c=${JSON.stringify(chunks)};let i=0;const next=()=>{if(i>=c.length)return;process.stdout.write(Buffer.from(c[i++],${JSON.stringify(encoding)}),()=>setTimeout(next,150));};next();`;
}

const observed = { lineTimestamps: 'observed' } as const;

describe('TIME-02.1 opt-in line timestamps and raw preservation', () => {
  it('TIME-02.1 defaults to off and raw, and lines rendering leaves raw bytes, cursors and hashes unchanged', async () => {
    const b = await broker();
    const source = 'alpha\nbeta\r\ngamma';
    const off = await runToEnd(
      b,
      nodeSpec(`process.stdout.write(${JSON.stringify(source)})`),
    );
    expect(off.status.streams[0]!.lineTiming).toBeNull();
    const raw = await readOnce(b, off.operationId);
    expect(raw.render).toBe('raw');
    expect(raw.renderedText).toBeNull();
    expect(raw.data).toBe(source);
    const lines = await readOnce(b, off.operationId, { render: 'lines' });
    expect(lines.render).toBe('lines');
    expect(lines.data).toBe('');
    expect(lines.renderedText).toBe(source);
    expect(lines.cursor).toBe(raw.cursor);

    const on = await runToEnd(
      b,
      nodeSpec(`process.stdout.write(${JSON.stringify(source)})`, observed),
    );
    const rawOn = await readOnce(b, on.operationId);
    expect(rawOn.data).toBe(source);
    expect(rawOn.cursor).toBe(raw.cursor);
    expect(sha256(await readStream(b, on.operationId))).toBe(
      sha256(await readStream(b, off.operationId)),
    );
  });

  it('TIME-02.1 BoundedOutput lines mode empties streams[].text and raw mode has null renderedText, explicitly for io_run and io_wait', async () => {
    const b = await broker();
    const source = 'one\ntwo\n';
    const session = await b.session();
    const run = await b.ok<{
      operation: { operationId: string };
      output: {
        streams: Array<{
          text: string;
          render: string;
          renderedText: string | null;
        }>;
      };
    }>('io_run', {
      session,
      requestId: b.requestId(),
      spec: nodeSpec(
        `process.stdout.write(${JSON.stringify(source)})`,
        observed,
      ),
      waitMs: 1_000,
      render: 'lines',
    });
    for (const stream of run.output.streams) {
      expect(stream.render).toBe('lines');
      expect(stream.text).toBe('');
      expect(typeof stream.renderedText).toBe('string');
    }
    await waitStatus(
      b,
      run.operation.operationId,
      settled,
      'lines run settled',
    );
    const waitLines = await b.ok<{
      output: {
        streams: Array<{
          name: string;
          text: string;
          render: string;
          renderedText: string | null;
        }>;
      };
    }>('io_wait', {
      session,
      operation: run.operation.operationId,
      cursor: { stdout: 0, stderr: 0 },
      maxWaitMs: 200,
      render: 'lines',
    });
    const stdoutLines = waitLines.output.streams.find(
      (s) => s.name === 'stdout',
    )!;
    expect(stdoutLines.render).toBe('lines');
    expect(stdoutLines.text).toBe('');
    expect(withoutSuffixes(stdoutLines.renderedText!)).toBe(source);
    const waitRaw = await b.ok<{
      output: {
        streams: Array<{
          name: string;
          text: string;
          render: string;
          renderedText: string | null;
        }>;
      };
    }>('io_wait', {
      session,
      operation: run.operation.operationId,
      cursor: { stdout: 0, stderr: 0 },
      maxWaitMs: 200,
      render: 'raw',
    });
    const stdoutRaw = waitRaw.output.streams.find((s) => s.name === 'stdout')!;
    expect(stdoutRaw.render).toBe('raw');
    expect(stdoutRaw.renderedText).toBeNull();
    expect(stdoutRaw.text).toBe(source);
  });

  it('TIME-02.1 a lines read returns the decoded source whether coverage is complete, partial or unavailable', async () => {
    const b = await broker({
      limits: limitsWith((limits) => {
        limits.timing.bytesPerStream = 64;
      }),
    });
    const source = Array.from({ length: 6 }, (_, i) => `line-${i}\n`);
    const unavailable = await runToEnd(b, nodeSpec(chunkedScript(source)));
    const complete = await runToEnd(
      b,
      nodeSpec(chunkedScript(source.slice(0, 2)), observed),
    );
    const partial = await runToEnd(
      b,
      nodeSpec(chunkedScript(source), observed),
    );
    const empty = await runToEnd(b, nodeSpec(`process.exit(0)`, observed));

    const off = await readOnce(b, unavailable.operationId, {
      render: 'lines',
    });
    expect(off.timingCoverage.state).toBe('unavailable');
    expect(off.renderedText).toBe(source.join(''));

    const all = await readOnce(b, complete.operationId, { render: 'lines' });
    expect(all.data).toBe('');
    expect(all.timingCoverage.state).toBe('complete');
    expect(withoutSuffixes(all.renderedText!)).toBe(
      source.slice(0, 2).join(''),
    );
    expect(suffixCount(all.renderedText!)).toBe(2);

    const some = await readOnce(b, partial.operationId, { render: 'lines' });
    expect(some.data).toBe('');
    expect(some.timingCoverage.state).toBe('partial');
    expect(some.timingCoverage.reason).toBe('budget-exhausted');
    expect(withoutSuffixes(some.renderedText!)).toBe(source.join(''));

    const nothing = await readOnce(b, empty.operationId, { render: 'lines' });
    expect(nothing.renderedText).toBe('');
    expect(nothing.data).toBe('');
    expect(nothing.truncated).toBe(false);
  });

  it('TIME-02.1 returns one human-visible representation and keeps the outer response clock separate', async () => {
    const b = await broker();
    const source = 'visible-once\nsecond-line\n';
    const run = await runToEnd(
      b,
      nodeSpec(`process.stdout.write(${JSON.stringify(source)})`, observed),
    );
    const reply = await b.client.callTool({
      name: 'io_read',
      arguments: {
        session: await b.session(),
        selector: {
          operation: run.operationId,
          streamNumber: 1,
          direction: 'out',
        },
        maxBytes: 4096,
        decoder: 'utf-8',
        render: 'lines',
      },
    });
    const envelope = reply.structuredContent as {
      ok: true;
      response: { serverTime: string; visibleText: string };
      result: LinesPage;
    };
    expect(envelope.result.data).toBe('');
    const blocks = reply.content as Array<{
      type: string;
      text?: string;
      _meta?: Record<string, unknown>;
    }>;
    const clock = blocks.filter(
      (block) => block._meta?.['node-repl/response-clock'] === true,
    );
    const human = blocks.filter(
      (block) => block._meta?.['node-repl/response-clock'] !== true,
    );
    expect(clock).toHaveLength(1);
    expect(clock[0]!.text).toBe(envelope.response.visibleText);
    expect(human).toHaveLength(1);
    const visible = human[0]!.text!;
    // The source appears once, through renderedText; no raw copy alongside it.
    expect(visible.split('visible-once').length - 1).toBe(1);
    expect(envelope.result.renderedText).not.toContain(
      envelope.response.serverTime,
    );
    expect(envelope.result.renderedText).not.toContain('Time:');
  });
});

describe('TIME-02.2 batch index and REPL observation semantics', () => {
  it('TIME-02.2 appends one 32-byte record per received batch with REPL observation time and no per-line samples', async () => {
    const b = await broker();
    const lines =
      Array.from({ length: 400 }, (_, i) => `row-${i}`).join('\n') + '\n';
    // The child claims an emission time far in the past inside its output.
    const claimed = '1999-01-01T00:00:00.000Z';
    const chunks = [lines, `claimed ${claimed}\n`, 'tail-line\n'];
    const before = realNow();
    const run = await runToEnd(b, nodeSpec(chunkedScript(chunks), observed));
    const after = realNow();
    const total = Buffer.byteLength(chunks.join(''));
    const stream = run.status.streams[0]!;
    expect(stream.lineTiming).toMatchObject({
      mode: 'observed',
      coverage: 'complete',
      indexedThrough: total,
    });
    const coverage = (await readOnce(b, run.operationId, { render: 'lines' }))
      .timingCoverage;
    expect(coverage.retainedBytes).toBe(coverage.retainedRecords * 32);
    // One sample per batch, never one per line: 402 lines, at most a few batches.
    expect(coverage.retainedRecords).toBeGreaterThanOrEqual(1);
    expect(coverage.retainedRecords).toBeLessThanOrEqual(chunks.length * 4);
    expect(coverage.retainedRecords).toBeLessThan(402);

    const receipt = stream.artifact;
    if (receipt !== null) {
      const sidecar = path.join(
        b.artifactsDirectory(),
        `${receipt.artifactId}.timing`,
      );
      const dump = fs.readFileSync(sidecar);
      expect(dump.length % 32).toBe(0);
      expect(dump.length / 32).toBe(coverage.retainedRecords);
      let expectedStart = 0;
      for (let offset = 0; offset < dump.length; offset += 32) {
        const start = Number(dump.readBigUInt64BE(offset));
        const end = Number(dump.readBigUInt64BE(offset + 8));
        const utc = Number(dump.readBigUInt64BE(offset + 16));
        const localOffset = dump.readInt16BE(offset + 24);
        expect(start).toBe(expectedStart);
        expect(end).toBeGreaterThan(start);
        expectedStart = end;
        // The time is the REPL's own observation, not the child's claim.
        expect(utc).toBeGreaterThanOrEqual(before);
        expect(utc).toBeLessThanOrEqual(after);
        expect(utc).not.toBe(Date.parse(claimed));
        expect(localOffset).toBe(-new Date(utc).getTimezoneOffset());
      }
      expect(expectedStart).toBe(total);
    }
  });
});

describe('TIME-02.3 caps, indexed prefix, and budget exhaustion', () => {
  it('TIME-02.3 reports the timing caps from limits.timing', async () => {
    const b = await broker();
    const timing = (await b.capabilitiesResult()).limits.timing;
    expect(timing).toEqual({
      recordBytes: 32,
      bytesPerStream: 131_072,
      bytesPerOperation: 524_288,
      bytesPerSession: 2_097_152,
      bytesPerInstallation: 8_388_608,
      residentBytesPerStream: 8_192,
      residentBytesGlobal: 1_048_576,
    });
  });

  it('TIME-02.3 at the cap stops indexing permanently, keeps the indexed prefix and raw I/O, and fabricates no later time', async () => {
    const b = await broker({
      limits: limitsWith((limits) => {
        limits.timing.bytesPerStream = 64;
      }),
    });
    const caps = await b.capabilitiesResult();
    expect(caps.limits.timing.bytesPerStream).toBe(64);
    const chunks = Array.from({ length: 6 }, (_, i) => `capped-${i}\n`);
    const run = await runToEnd(b, nodeSpec(chunkedScript(chunks), observed));
    const total = Buffer.byteLength(chunks.join(''));
    const stream = run.status.streams[0]!;
    // Raw I/O continued past the cap.
    expect(stream.counters.retained).toBe(total);
    expect((await readStream(b, run.operationId)).toString()).toBe(
      chunks.join(''),
    );
    expect(stream.lineTiming).toMatchObject({
      indexing: false,
      coverage: 'partial',
      reason: 'budget-exhausted',
    });
    const indexedThrough = stream.lineTiming!.indexedThrough!;
    expect(indexedThrough).toBeGreaterThan(0);
    expect(indexedThrough).toBeLessThan(total);
    const page = await readOnce(b, run.operationId, { render: 'lines' });
    expect(page.timingCoverage.retainedRecords).toBe(2);
    expect(page.timingCoverage.indexedThrough).toBe(indexedThrough);
    // Only items completed inside the indexed prefix carry a suffix.
    const rendered = page.renderedText!;
    expect(withoutSuffixes(rendered)).toBe(chunks.join(''));
    let consumed = 0;
    for (const line of rendered.split('\n').slice(0, -1)) {
      const sourceLine = line.replace(/\[\d{2}:\d{2}:\d{2}\.\d{3}\] $/, '');
      consumed += Buffer.byteLength(sourceLine) + 1;
      expect(SUFFIX.test(line + '\n'), sourceLine).toBe(
        consumed <= indexedThrough,
      );
      SUFFIX.lastIndex = 0;
    }
  });
});

describe('TIME-02.4 sidecar persistence and timing coverage', () => {
  it('TIME-02.4 persists a quota-charged sidecar only for captured output and removes it with the data', async () => {
    const b = await broker();
    const lines =
      Array.from({ length: 2_000 }, (_, i) => `sidecar-${i}`).join('\n') + '\n';
    const run = await runToEnd(
      b,
      nodeSpec(`process.stdout.write(${JSON.stringify(lines)})`, observed),
    );
    const receipt = stdoutReceipt(run.status);
    const sidecar = path.join(
      b.artifactsDirectory(),
      `${receipt.artifactId}.timing`,
    );
    expect(fs.existsSync(sidecar)).toBe(true);
    const size = fs.statSync(sidecar).size;
    expect(size).toBeGreaterThan(0);
    expect(storeDiagnostics(b).timingBytes).toBeGreaterThanOrEqual(size);
    await b.ok('io_artifact_release', { receipt: receipt.receiptId });
    expect(fs.existsSync(sidecar)).toBe(false);
    expect(storeDiagnostics(b).timingBytes).toBe(0);
  });

  it('TIME-02.4 preview-only timing never enables capture or a sidecar', async () => {
    const b = await broker();
    const before = new Set(
      fs.existsSync(b.artifactsDirectory())
        ? fs.readdirSync(b.artifactsDirectory())
        : [],
    );
    const run = await runToEnd(
      b,
      nodeSpec(payloadScript(5_000), {
        capture: 'preview',
        previewBytes: 200,
        lineTimestamps: 'observed',
      }),
    );
    const stream = run.status.streams[0]!;
    expect(stream.disposition).toBe('preview-truncated');
    expect(stream.artifact).toBeNull();
    const after = fs.existsSync(b.artifactsDirectory())
      ? fs.readdirSync(b.artifactsDirectory())
      : [];
    expect(after.filter((name) => !before.has(name))).toEqual([]);
  });

  it('TIME-02.4 a missing sidecar reports unavailable coverage, renders no suffix and withholds no text', async () => {
    let b = await broker();
    const lines =
      Array.from({ length: 1_500 }, (_, i) => `missing-${i}`).join('\n') + '\n';
    const run = await runToEnd(
      b,
      nodeSpec(`process.stdout.write(${JSON.stringify(lines)})`, observed),
    );
    const receipt = stdoutReceipt(run.status);
    const root = b.root;
    const state = b.stateDirectory;
    await stopBroker(b);
    fs.rmSync(path.join(state, 'artifacts', `${receipt.artifactId}.timing`), {
      force: true,
    });
    b = await broker({ root, stateDirectory: state });
    const page = await b.ok<LinesPage>('io_artifact_read', {
      receipt: receipt.receiptId,
      maxBytes: 262_144,
      decoder: 'utf-8',
      render: 'lines',
    });
    expect(page.timingCoverage.state).toBe('unavailable');
    expect(page.timingCoverage.reason).toBe('missing-sidecar');
    expect(page.renderedText).toBe(lines);
    expect(suffixCount(page.renderedText!)).toBe(0);
    expect(page.data).toBe('');
  });

  it('TIME-02.4 a suffix appears only at a recorded completion offset, never on an unindexed item', async () => {
    const b = await broker();
    // The first batch ends mid-line; the line completes in the second batch.
    const chunks = ['first-part-', 'completed\nsecond\n', 'unterminated-tail'];
    const run = await runToEnd(b, nodeSpec(chunkedScript(chunks), observed));
    const page = await readOnce(b, run.operationId, { render: 'lines' });
    const rendered = page.renderedText!;
    expect(withoutSuffixes(rendered)).toBe(chunks.join(''));
    expect(page.timingCoverage.state).toBe('complete');
    expect(suffixCount(rendered)).toBe(2);
    // The EOF fragment has no completion and so no suffix.
    expect(rendered.endsWith('unterminated-tail')).toBe(true);
  });
});

describe('TIME-02.5 line completion and decoder state', () => {
  it('TIME-02.5 UTF-16LE U+4E0A followed by LF is bytes 0a 4e 0a 00 and exactly one delimiter', async () => {
    const b = await broker();
    const run = await runToEnd(
      b,
      nodeSpec(
        `process.stdout.write(Buffer.from([0x0a,0x4e,0x0a,0x00]))`,
        observed,
      ),
    );
    expect((await readStream(b, run.operationId)).toString('hex')).toBe(
      '0a4e0a00',
    );
    const page = await readOnce(b, run.operationId, {
      decoder: 'utf-16le',
      render: 'lines',
    });
    expect(withoutSuffixes(page.renderedText!)).toBe('上\n');
    expect(page.cursor).toBe(4);
    expect(suffixCount(page.renderedText!)).toBe(1);
  });

  it('TIME-02.5 split CRLF, bare CR and EOF fragments complete on the batch holding the final delimiter byte', async () => {
    const b = await broker();
    const chunks = ['alpha\r', '\nbeta\rprogress\r\n', 'eof-fragment'];
    const run = await runToEnd(b, nodeSpec(chunkedScript(chunks), observed));
    const page = await readOnce(b, run.operationId, { render: 'lines' });
    const rendered = page.renderedText!;
    expect(withoutSuffixes(rendered)).toBe(chunks.join(''));
    // One completion for the split CRLF, one for the bare CR progress item, one
    // for the CRLF; none for the EOF fragment.
    expect(suffixCount(rendered)).toBe(3);
    expect(rendered).toMatch(/^alpha\[\d{2}:\d{2}:\d{2}\.\d{3}\] \r\n/);
  });

  it('TIME-02.5 paginates by source bytes, keeps decoder state across pages and always makes progress', async () => {
    const b = await broker();
    const long = 'L'.repeat(700);
    const source = `${long}\n€€€\n\n\n\r\nshorté\nend-fragment`;
    const run = await runToEnd(
      b,
      nodeSpec(`process.stdout.write(${JSON.stringify(source)})`, observed),
    );
    const bytes = await readStream(b, run.operationId);
    expect(bytes.toString('utf8')).toBe(source);
    for (const maxBytes of [7, 64, 257]) {
      const followed = await followLines(b, run.operationId, maxBytes);
      // Concatenated pages minus generated suffixes are exactly the source.
      expect(withoutSuffixes(followed.rendered), `maxBytes ${maxBytes}`).toBe(
        source,
      );
      const last = followed.pages.at(-1)!;
      expect(last.cursor).toBe(bytes.length);
      // A long line is emitted as bounded fragments, never held for a newline.
      expect(followed.pages.length).toBeGreaterThan(
        Math.floor(700 / maxBytes) - 1,
      );
      for (const page of followed.pages.slice(0, -1))
        expect(
          Buffer.byteLength(withoutSuffixes(page.renderedText!)),
        ).toBeLessThanOrEqual(maxBytes);
    }
    // Suffixes were generated: the timing of completed lines is present.
    const whole = await readOnce(b, run.operationId, { render: 'lines' });
    expect(suffixCount(whole.renderedText!)).toBe(6);
  });

  it('TIME-02.5 a known suffix is reserved before its completion bytes and continues on a fresh page', async () => {
    const b = await broker();
    const source = 'abcd\nefgh\n';
    const run = await runToEnd(
      b,
      nodeSpec(`process.stdout.write(${JSON.stringify(source)})`, observed),
    );
    // A page that fits the line but not its suffix must not consume the
    // terminator without the suffix.
    const followed = await followLines(b, run.operationId, 6);
    expect(withoutSuffixes(followed.rendered)).toBe(source);
    expect(suffixCount(followed.rendered)).toBe(2);
    for (const page of followed.pages) {
      const text = page.renderedText ?? '';
      if (/\r?\n$/.test(text)) expect(suffixCount(text)).toBeGreaterThan(0);
    }
  });
});

describe('TIME-02.6 producer, read, and fixture mappings', () => {
  it('TIME-02.6 replay and restart keep the recorded time stable and raw hashes equal', async () => {
    let b = await broker();
    const lines =
      Array.from({ length: 1_200 }, (_, i) => `stable-${i}`).join('\n') + '\n';
    const run = await runToEnd(
      b,
      nodeSpec(`process.stdout.write(${JSON.stringify(lines)})`, observed),
    );
    const receipt = stdoutReceipt(run.status);
    const read = () =>
      b.ok<LinesPage>('io_artifact_read', {
        receipt: receipt.receiptId,
        maxBytes: 262_144,
        decoder: 'utf-8',
        render: 'lines',
      });
    const first = await read();
    const replay = await read();
    expect(replay.renderedText).toBe(first.renderedText);
    expect(suffixCount(first.renderedText!)).toBe(1_200);
    const rawHash = sha256((await readArtifact(b, receipt.receiptId)).bytes);
    b = await restart(b);
    const afterRestart = await read();
    expect(afterRestart.renderedText).toBe(first.renderedText);
    expect(afterRestart.timingCoverage).toEqual(first.timingCoverage);
    expect(sha256((await readArtifact(b, receipt.receiptId)).bytes)).toBe(
      rawHash,
    );
  });

  it('TIME-02.6 a legitimately empty source renders an empty string that is not a no-progress failure', async () => {
    const b = await broker();
    const run = await runToEnd(b, nodeSpec(`process.exit(0)`, observed));
    const page = await readOnce(b, run.operationId, {
      render: 'lines',
      maxBytes: 8,
    });
    expect(page.renderedText).toBe('');
    expect(page.cursor).toBe(0);
    expect(page.truncated).toBe(false);
  });
});

describe('TIME-02.7 v1 scope and no content inspection', () => {
  it('TIME-02.7 lineTimestamps is an OutputSpec presentation option, not a line-iteration or wait-for-output helper', async () => {
    const b = await broker();
    const helper =
      /(?:^|[^a-z])(?:read[_-]?lines|iterate[_-]?lines|jsonl|wait[_-]?for[_-]?output)(?:[^a-z]|$)/i;
    expect(b.tools.filter((name) => helper.test(name))).toEqual([]);
    const accepted = await runToEnd(
      b,
      nodeSpec(`process.stdout.write('scope\\n')`, observed),
    );
    expect(accepted.status.streams[0]!.lineTiming?.mode).toBe('observed');
    const refused = await b.refused('io_run', {
      session: await b.session(),
      requestId: b.requestId(),
      spec: nodeSpec(`process.stdout.write('x')`, {
        lineTimestamps: 'per-line' as unknown as 'observed',
      }),
    });
    expect(refused.code).toBe('ARGUMENT_INVALID');
  });

  it('TIME-02.7 renders every source byte as decoded, with no content inspection', async () => {
    const b = await broker();
    const source = [
      '{"json":true,"nested":[1,2]}',
      'password=hunter2 token=abc',
      '\u0000\u0007 control and \u{1f600} emoji',
      'ERROR WARN FATAL',
      '',
    ].join('\n');
    const run = await runToEnd(
      b,
      nodeSpec(`process.stdout.write(${JSON.stringify(source)})`, observed),
    );
    const page = await readOnce(b, run.operationId, { render: 'lines' });
    expect(withoutSuffixes(page.renderedText!)).toBe(source);
    const raw = await readOnce(b, run.operationId);
    expect(raw.data).toBe(source);
  });
});

describe('TIME-02.8 binary and terminal rendering intentionally unsupported', () => {
  it('TIME-02.8 a binary lines render returns the defined unsupported result while the response clock still works', async () => {
    const b = await broker();
    const run = await runToEnd(
      b,
      nodeSpec(`process.stdout.write(Buffer.from([0,1,2,255,10]))`, observed),
    );
    const reply = await b.call('io_read', {
      session: await b.session(),
      selector: {
        operation: run.operationId,
        streamNumber: 1,
        direction: 'out',
      },
      maxBytes: 64,
      decoder: 'bytes',
      render: 'lines',
    });
    expect(reply.ok).toBe(false);
    if (reply.ok) return;
    expect(reply.error.code).toBe('CAPABILITY_UNAVAILABLE');
    expect(Number.isNaN(Date.parse(reply.response.serverTime))).toBe(false);
    expect(reply.response.visibleText).toContain(reply.response.serverTime);
    // The raw bytes remain readable.
    expect((await readStream(b, run.operationId)).toString('hex')).toBe(
      '000102ff0a',
    );
  });

  it('TIME-02.8 a terminal lines render returns the defined unsupported result', async () => {
    const b = await broker();
    const caps = await b.capabilitiesResult();
    expect(caps.terminal.supported).toBe(true);
    const run = await runToEnd(
      b,
      nodeSpec(`process.stdout.write('pty-line\\r\\n')`, observed, {
        mode: 'terminal',
      }),
    );
    const terminal = run.status.streams.find(
      (entry) => entry.stream.media === 'terminal',
    );
    expect(terminal).toBeDefined();
    const reply = await b.call('io_read', {
      session: await b.session(),
      selector: {
        operation: run.operationId,
        streamNumber: terminal!.stream.streamNumber,
        direction: 'out',
      },
      maxBytes: 4096,
      decoder: 'utf-8',
      render: 'lines',
    });
    expect(reply.ok).toBe(false);
    if (reply.ok) return;
    expect(reply.error.code).toBe('CAPABILITY_UNAVAILABLE');
    expect(Number.isNaN(Date.parse(reply.response.serverTime))).toBe(false);
  });

  it('TIME-02.8 native-copy paths are not parsed', async () => {
    const b = await broker();
    const source = path.join(b.root, 'native-copy-source.bin');
    const sink = path.join(b.root, 'native-copy-sink.bin');
    const data = Buffer.concat([
      Buffer.from('a\r\nb\rc\n', 'utf8'),
      Buffer.from([0x0a, 0x4e, 0x0a, 0x00, 0xff, 0xfe]),
    ]);
    fs.writeFileSync(source, data);
    const started = await b.ok<{ operation: { operationId: string } }>(
      'io_run',
      {
        session: await b.session(),
        requestId: b.requestId(),
        spec: { kind: 'copy', source: { path: source }, sink: { path: sink } },
        waitMs: 200,
      },
    );
    const final = await waitStatus(
      b,
      started.operation.operationId,
      settled,
      'native copy settled',
    );
    expect(final.terminal).toBe('succeeded');
    expect(fs.readFileSync(sink).equals(data)).toBe(true);
    for (const stream of final.streams) {
      expect(stream.lineTiming).toBeNull();
      const reply = await b.call('io_read', {
        session: await b.session(),
        selector: {
          operation: started.operation.operationId,
          streamNumber: stream.stream.streamNumber,
          direction: stream.stream.direction,
        },
        maxBytes: 64,
        decoder: 'utf-8',
        render: 'lines',
      });
      // A copy path is never parsed into rendered lines.
      expect(reply.ok).toBe(false);
    }
  });
});
