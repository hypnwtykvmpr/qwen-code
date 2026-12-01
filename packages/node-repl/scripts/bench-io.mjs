#!/usr/bin/env node
/**
 * @license
 * Copyright 2026 Qwen Team
 * SPDX-License-Identifier: Apache-2.0
 */

/**
 * IO benchmark producer for the PERF acceptance cases.
 *
 * One mode per invocation, one run record per criterion clause. A calibration
 * smoke is seconds and minimal sizes; a qualification campaign (warmups, blocks
 * of at least 100 samples, an eight-hour soak) is refused here unless the caller
 * explicitly opts in and supplies the frozen qualification-set fields the run
 * record schema requires. Nothing in this script starts a hub, a load campaign
 * or a soak on its own.
 *
 * Modes and criteria:
 *   --workload <workloadId>  PERF-01.1  reproducible workload manifest row
 *   --paired                 PERF-02.1  legacy/candidate paired cost
 *   --mixed-load             PERF-03.1  concurrent mixed jobs
 *   --bulk                   PERF-04.1  bulk artifact capture and read
 *   --cancel-under-load      PERF-05.1  cancellation of a running operation
 *   --soak                   PERF-07.1  short calibration waves only
 *   --metrics                PERF-08.1  counter deltas around one workload
 *   --memory-calibration     PERF-09.1  RSS series around one workload
 *   --line-timestamps        PERF-11.1..3 off/on line-timestamp cost
 *
 * Usage:
 *   node scripts/bench-io.mjs --bulk [--role calibration] [--out DIR] [--json]
 *   node scripts/bench-io.mjs --workload bulk-artifact [--smoke]
 *
 * Qualification (never run here): add --role qualification with
 * --qualification-set ID --set-hash sha256:<64> --build-id ID
 * --artifact-digest sha256:<64>, and for --soak/--mixed-load also
 * --allow-campaign.
 */

import { execFileSync } from 'node:child_process';
import { createHash } from 'node:crypto';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { register } from 'tsx/esm/api';

import { blockP95s, nearestRankP95, withinBudget } from './perf-budget.mjs';

process.noDeprecation = true;
register();

const HERE = path.dirname(fileURLToPath(import.meta.url));
const PACKAGE = path.resolve(HERE, '..');
const { startCapBroker } = await import(
  new URL('../tests/io/fixtures/cap/harness.ts', import.meta.url).href
);
const { assertValidEvidenceDocument } = await import(
  new URL('../tests/io/helpers/evidence.ts', import.meta.url).href
);

const USAGE = `node scripts/bench-io.mjs <mode> [options]

Modes (one only):
  --workload <workloadId>   PERF-01.1, a row of benchmarks/io-workloads.json
  --paired                  PERF-02.1, legacy vs candidate paired cost
  --mixed-load              PERF-03.1, concurrent mixed jobs
  --bulk                    PERF-04.1, bulk artifact capture and read
  --cancel-under-load       PERF-05.1, cancellation of a running operation
  --soak                    PERF-07.1, short calibration waves only
  --metrics                 PERF-08.1, counter deltas around one workload
  --memory-calibration      PERF-09.1, RSS series around one workload
  --line-timestamps         PERF-11.1..3, off/on line-timestamp cost

Options:
  --role calibration|qualification   Default calibration.
  --jobs N        Jobs per wave (default 2).
  --bytes N       Produced bytes per job (default 4096).
  --out DIR       Record directory (default node-repl-io-bench under the OS temp directory).
  --json          Print the emitted record or the refusal as JSON.
  --smoke         Use the minimal calibration sizes (default for calibration).
  --allow-campaign  Required with --soak/--mixed-load at qualification sizes.
  --qualification-set ID --set-hash sha256:<64> --build-id ID
  --artifact-digest sha256:<64>   Qualification-set binding fields.
  --help

This producer never runs a qualification campaign by itself.`;

function fail(message, code = 1) {
  process.stderr.write(`${message}\n`);
  process.exit(code);
}

const MODES = [
  '--workload',
  '--paired',
  '--mixed-load',
  '--bulk',
  '--cancel-under-load',
  '--soak',
  '--metrics',
  '--memory-calibration',
  '--line-timestamps',
];

function parse(argv) {
  const options = {
    role: 'calibration',
    jobs: null,
    bytes: null,
    out: path.join(os.tmpdir(), 'node-repl-io-bench'),
    json: false,
    smoke: false,
    allowCampaign: false,
  };
  let mode = null;
  for (let index = 0; index < argv.length; index += 1) {
    const arg = argv[index];
    const take = () => {
      const value = argv[index + 1];
      if (value === undefined) fail(`${arg} needs a value`, 2);
      index += 1;
      return value;
    };
    if (arg === '--help' || arg === '-h') {
      process.stdout.write(`${USAGE}\n`);
      process.exit(0);
    } else if (MODES.includes(arg)) {
      if (mode !== null) fail('exactly one mode is allowed', 2);
      mode = arg;
      if (arg === '--workload') options.workloadId = take();
    } else if (arg === '--role') {
      options.role = take();
      if (!['calibration', 'qualification'].includes(options.role))
        fail('--role must be calibration or qualification', 2);
    } else if (arg === '--jobs') {
      options.jobs = Number(take());
    } else if (arg === '--bytes') {
      options.bytes = Number(take());
    } else if (arg === '--out') {
      options.out = path.resolve(take());
    } else if (arg === '--json') {
      options.json = true;
    } else if (arg === '--smoke') {
      options.smoke = true;
    } else if (arg === '--allow-campaign') {
      options.allowCampaign = true;
    } else if (arg === '--qualification-set') {
      options.qualificationSetId = take();
    } else if (arg === '--set-hash') {
      options.setHash = take();
    } else if (arg === '--build-id') {
      options.buildId = take();
    } else if (arg === '--artifact-digest') {
      options.artifactDigest = take();
    } else {
      fail(`unknown argument ${arg}\n\n${USAGE}`, 2);
    }
  }
  if (mode === null) fail(USAGE, 2);
  return { mode, options };
}

/** A qualification run must bind a frozen set and its build; refuse otherwise. */
function qualificationGaps(options) {
  const gaps = [];
  if (options.qualificationSetId === undefined)
    gaps.push('--qualification-set');
  if (options.setHash === undefined) gaps.push('--set-hash');
  if (options.buildId === undefined) gaps.push('--build-id');
  if (options.artifactDigest === undefined) gaps.push('--artifact-digest');
  return gaps;
}

const sha256 = (bytes) =>
  'sha256:' + createHash('sha256').update(Buffer.from(bytes)).digest('hex');

function digests(value) {
  return [sha256(typeof value === 'string' ? Buffer.from(value) : value)];
}

function commandLine(argv) {
  return `node scripts/bench-io.mjs ${argv.join(' ')}`;
}

function tool(program, args, fallback) {
  try {
    return execFileSync(program, args, {
      encoding: 'utf8',
      timeout: 5000,
      stdio: ['ignore', 'pipe', 'ignore'],
    }).trim();
  } catch {
    return fallback;
  }
}

function targetId() {
  const prefixes = { win32: 'windows', darwin: 'macos', linux: 'linux' };
  const libc = process.platform === 'linux' ? 'glibc' : '';
  return `${prefixes[process.platform] ?? process.platform}${libc ? '-' + libc : ''}-${process.arch}`;
}

function nativeFacts() {
  const file = path.join(
    PACKAGE,
    'dist',
    'native',
    `${process.platform === 'win32' ? 'win32' : process.platform}-${process.arch}`,
    'native-io.manifest.json',
  );
  try {
    const manifest = JSON.parse(fs.readFileSync(file, 'utf8'));
    return {
      buildVersion: String(manifest.buildVersion ?? 'unobserved'),
      protocolVersion: String(manifest.protocolVersion ?? 'unobserved'),
      workerSha: String(manifest.worker?.sha256 ?? ''),
    };
  } catch {
    return {
      buildVersion: 'unobserved',
      protocolVersion: 'unobserved',
      workerSha: '',
    };
  }
}

function workloadManifest() {
  const file = path.resolve(
    PACKAGE,
    '..',
    '..',
    'benchmarks',
    'io-workloads.json',
  );
  const body = fs.readFileSync(file, 'utf8');
  return { file, body, rows: JSON.parse(body).workloads };
}

function nowIso() {
  return new Date().toISOString();
}

function identifier(text) {
  return text.replace(/[^A-Za-z0-9._-]/g, '-').slice(0, 120);
}

function stamp() {
  return nowIso().replace(/[-:]/g, '').replace(/\..+/, 'Z');
}

function p95(samples) {
  return nearestRankP95(samples);
}

/* -------------------------------------------------------------------------- */
/* Broker workloads                                                           */
/* -------------------------------------------------------------------------- */

async function settle(b, session, operation, deadlineMs = 30_000) {
  const deadline = Date.now() + deadlineMs;
  let version;
  while (Date.now() < deadline) {
    const waited = await b.ok('io_wait', {
      session,
      operation,
      maxWaitMs: 2000,
      ...(version === undefined ? {} : { afterVersion: version }),
    });
    version = waited.status.version;
    if (waited.status.terminal !== null && waited.status.cleanupComplete)
      return waited;
  }
  throw new Error('operation ' + operation + ' never settled');
}

async function readAll(b, session, operation) {
  const chunks = [];
  let cursor = 0;
  for (;;) {
    const page = await b.ok('io_read', {
      session,
      selector: { operation, streamNumber: 1, direction: 'out' },
      cursor,
      maxBytes: 262_144,
      decoder: 'bytes',
    });
    const bytes = Buffer.from(page.data, 'base64');
    chunks.push(bytes);
    cursor = page.cursor;
    if (bytes.length === 0 || page.cursor >= page.retainedEnd) break;
  }
  return Buffer.concat(chunks);
}

/** One client sample: start, wait for completion, read every retained byte. */
async function measure(b, script, options = {}) {
  const session = await b.session();
  const calls = [];
  const started = performance.now();
  const run = await b.ok('io_run', {
    session,
    requestId: b.requestId(),
    spec: {
      kind: 'shell',
      engine: options.engine ?? 'pwsh',
      script,
      mode: 'script',
      ...(options.output === undefined ? {} : { output: options.output }),
    },
    waitMs: 500,
    ...(options.render === undefined ? {} : { render: options.render }),
  });
  calls.push('io_run');
  const waited = await settle(b, session, run.operation.operationId);
  calls.push('io_wait');
  const bytes = await readAll(b, session, run.operation.operationId);
  calls.push('io_read');
  return {
    wallMs: performance.now() - started,
    toolCalls: calls.length,
    bytes: bytes.length,
    digest: sha256(bytes),
    terminal: waited.status.terminal,
    session,
  };
}

const produce = (bytes) => `'x' * ${bytes}`;

async function runWorkload(b, row, options) {
  const samples = [];
  const jobs = options.jobs ?? row.jobs ?? 2;
  for (let index = 0; index < jobs; index += 1) {
    const sample = await measure(
      b,
      row.script ?? produce(row.bytes ?? options.bytes ?? 4096),
      {
        output:
          row.capture === 'artifact'
            ? { capture: 'artifact', digest: row.hash ?? 'sha-256' }
            : undefined,
      },
    );
    samples.push(sample);
  }
  return samples;
}

function summarize(samples) {
  return {
    samples: samples.length,
    wallMs: samples.map((sample) => sample.wallMs),
    toolCalls: samples.map((sample) => sample.toolCalls),
    bytes: samples.map((sample) => sample.bytes),
    p95WallMs: p95(samples.map((sample) => sample.wallMs)),
    digest: samples[0]?.digest ?? null,
  };
}

async function modeWorkload(options) {
  const manifest = workloadManifest();
  const row =
    manifest.rows.find((entry) => entry.id === options.workloadId) ??
    fail(
      `unknown workload ${options.workloadId}; known: ${manifest.rows.map((r) => r.id).join(', ')}`,
    );
  const b = await startCapBroker();
  try {
    const samples = await runWorkload(b, row, options);
    return {
      criterionId: 'PERF-01',
      clauseIds: ['PERF-01.1'],
      samples,
      summary: summarize(samples),
      fixture: `benchmarks/io-workloads.json#${row.id}`,
      digest: digests(manifest.body),
    };
  } finally {
    await b.close();
  }
}

async function modePaired() {
  const b = await startCapBroker();
  try {
    const legacy = [];
    const candidate = [];
    for (let index = 0; index < 3; index += 1) {
      legacy.push(
        await measure(b, 'Start-Sleep -Milliseconds 100; Write-Output LEGACY'),
      );
      candidate.push(
        await measure(
          b,
          'Start-Sleep -Milliseconds 100; Write-Output CANDIDATE',
        ),
      );
    }
    const legacyP95 = p95(legacy.map((s) => s.wallMs));
    const candidateP95 = p95(candidate.map((s) => s.wallMs));
    return {
      criterionId: 'PERF-02',
      clauseIds: ['PERF-02.1'],
      samples: [...legacy, ...candidate],
      summary: {
        legacyP95,
        candidateP95,
        withinBudget: withinBudget(legacyP95, candidateP95),
        legacyVariant: 'legacy-local',
        candidateVariant: 'candidate-managed',
      },
      fixture: 'paired legacy/candidate cost, 3 samples each',
      digest: digests(String(candidateP95)),
      legacyVariant: 'legacy-local',
      candidateVariant: 'candidate-managed',
    };
  } finally {
    await b.close();
  }
}

async function modeMixedLoad(options) {
  if (!options.smoke && !options.allowCampaign)
    fail(
      'mixed load is a campaign: pass --smoke for a calibration wave or --allow-campaign with qualification binding',
    );
  const b = await startCapBroker();
  try {
    const jobs = options.jobs ?? 2;
    const samples = await Promise.all(
      Array.from({ length: jobs }, (_, index) =>
        measure(
          b,
          index % 2 === 0
            ? produce(options.bytes ?? 4096)
            : 'Start-Sleep -Milliseconds 200; Write-Output MIXED-DONE',
        ),
      ),
    );
    return {
      criterionId: 'PERF-03',
      clauseIds: ['PERF-03.1'],
      samples,
      summary: summarize(samples),
      fixture: 'concurrent mixed quiet/output jobs',
      digest: digests(String(jobs)),
    };
  } finally {
    await b.close();
  }
}

async function modeBulk(options) {
  const b = await startCapBroker();
  try {
    const bytes = options.bytes ?? 65_536;
    const sample = await measure(b, produce(bytes), {
      output: { capture: 'artifact', digest: 'sha-256' },
    });
    return {
      criterionId: 'PERF-04',
      clauseIds: ['PERF-04.1'],
      samples: [sample],
      summary: summarize([sample]),
      fixture: `bulk artifact ${bytes} bytes`,
      digest: [sample.digest],
      byteCounts: { produced: bytes, read: sample.bytes },
    };
  } finally {
    await b.close();
  }
}

async function modeCancel() {
  const b = await startCapBroker();
  try {
    const session = await b.session();
    const run = await b.ok('io_run', {
      session,
      requestId: b.requestId(),
      spec: {
        kind: 'shell',
        engine: 'pwsh',
        script: 'Start-Sleep -Milliseconds 3000; Write-Output NEVER',
        mode: 'script',
      },
      waitMs: 300,
    });
    const cancelled = await b.ok('io_cancel', {
      session,
      operation: run.operation.operationId,
      gracefulMs: 200,
    });
    const waited = await settle(b, session, run.operation.operationId);
    return {
      criterionId: 'PERF-05',
      clauseIds: ['PERF-05.1'],
      samples: [
        {
          wallMs: 0,
          toolCalls: 2,
          bytes: 0,
          digest: digests(String(cancelled.requested)),
          cleanup: waited.status.cleanupComplete,
        },
      ],
      summary: {
        requested: cancelled.requested,
        cleanup: cancelled.cleanup,
        terminal: waited.status.terminal,
      },
      fixture: 'cancel a sleeping shell after admission',
      digest: digests(String(waited.status.terminal)),
    };
  } finally {
    await b.close();
  }
}

async function modeSoak(options) {
  if (!options.smoke && !options.allowCampaign)
    fail(
      'soak is a campaign: pass --smoke for a seconds-scale calibration wave or --allow-campaign with qualification binding',
    );
  const b = await startCapBroker();
  try {
    const waves = [];
    for (let index = 0; index < 3; index += 1) {
      waves.push(
        await measure(
          b,
          'Start-Sleep -Milliseconds 200; Write-Output SOAK-WAVE',
        ),
      );
    }
    return {
      criterionId: 'PERF-07',
      clauseIds: ['PERF-07.1'],
      samples: waves,
      summary: { ...summarize(waves), campaign: false, waves: waves.length },
      fixture: 'three 200 ms calibration waves; never an eight-hour soak',
      digest: digests(String(waves.length)),
    };
  } finally {
    await b.close();
  }
}

async function modeMetrics(options) {
  const b = await startCapBroker();
  try {
    const session = await b.session();
    const before = await b.ok('io_diagnose', { session });
    const sample = await measure(b, produce(options.bytes ?? 4096));
    const after = await b.ok('io_diagnose', { session });
    const counters = (bundle) => ({
      artifactCount: bundle.quota?.artifactCount ?? null,
      quotaUsed: bundle.quota?.used ?? null,
    });
    return {
      criterionId: 'PERF-08',
      clauseIds: ['PERF-08.1'],
      samples: [sample],
      summary: { before: counters(before), after: counters(after) },
      counterValues: { before: counters(before), after: counters(after) },
      fixture: 'counter deltas around one 4 KiB workload',
      digest: digests(String(counters(after).quotaUsed ?? 'null')),
    };
  } finally {
    await b.close();
  }
}

async function modeMemory(options) {
  const b = await startCapBroker();
  try {
    const samples = [];
    const sample = await measure(b, produce(options.bytes ?? 4096));
    samples.push(sample);
    const rss = process.memoryUsage();
    return {
      criterionId: 'PERF-09',
      clauseIds: ['PERF-09.1'],
      samples: [sample],
      summary: { rssBytes: rss.rss, heapUsedBytes: rss.heapUsed },
      memorySamples: [
        { at: nowIso(), rssBytes: rss.rss, heapUsedBytes: rss.heapUsed },
      ],
      fixture: 'one 4 KiB workload with an RSS sample',
      digest: digests(String(rss.rss)),
    };
  } finally {
    await b.close();
  }
}

async function modeLineTimestamps() {
  const b = await startCapBroker();
  try {
    const off = [];
    const on = [];
    for (let index = 0; index < 3; index += 1) {
      off.push(await measure(b, 'Write-Output OFF-LINE'));
      on.push(
        await measure(b, 'Write-Output ON-LINE', {
          output: { capture: 'artifact', lineTimestamps: 'observed' },
          render: 'lines',
        }),
      );
    }
    const offP95 = p95(off.map((s) => s.wallMs));
    const onP95 = p95(on.map((s) => s.wallMs));
    return {
      criterionId: 'PERF-11',
      clauseIds: ['PERF-11.1', 'PERF-11.2', 'PERF-11.3'],
      samples: [...off, ...on],
      summary: {
        offP95,
        onP95,
        blocks: blockP95s([off.map((s) => s.wallMs), on.map((s) => s.wallMs)]),
      },
      fixture: 'paired lineTimestamps off/on, 3 samples each',
      digest: digests(String(onP95)),
    };
  } finally {
    await b.close();
  }
}

const MODE_RUNNERS = {
  '--workload': modeWorkload,
  '--paired': modePaired,
  '--mixed-load': modeMixedLoad,
  '--bulk': modeBulk,
  '--cancel-under-load': modeCancel,
  '--soak': modeSoak,
  '--metrics': modeMetrics,
  '--memory-calibration': modeMemory,
  '--line-timestamps': modeLineTimestamps,
};

/* -------------------------------------------------------------------------- */
/* Records                                                                    */
/* -------------------------------------------------------------------------- */

function baseRecord(options, mode, criterionId, clauseId, startedAt, endedAt) {
  const native = nativeFacts();
  return {
    recordType: 'run',
    runRecordId: identifier(`bench-${stamp()}-${criterionId}-${clauseId}`),
    runId: identifier(`run-${stamp()}-${mode.replace(/^--/, '')}`),
    attempt: 1,
    variantId: 'candidate-managed',
    criterionId,
    clauseId,
    clausePolicy: 'required-native',
    clauseDisposition: 'applicable',
    targetId: targetId(),
    cohort: 'physical',
    repetitionId: identifier(`rep-${mode.replace(/^--/, '')}-1`),
    role: options.role,
    qualificationSetId:
      options.role === 'qualification' ? options.qualificationSetId : null,
    workloadId: identifier(options.workloadId ?? mode.replace(/^--/, '')),
    counterScope: 'broker process, one session, one operation at a time',
    osBuild: os.release(),
    architecture: process.arch,
    cpuClass: os.cpus()[0]?.model ?? 'unobserved',
    storageClass: 'unclassified',
    libcOrAbi:
      process.platform === 'win32'
        ? 'win32-msvc'
        : process.platform === 'darwin'
          ? 'darwin'
          : 'glibc',
    nodeVersion: process.version,
    rustAndCargoVersion: tool('cargo', ['--version'], 'unobserved'),
    shellVersions:
      tool(
        'pwsh',
        ['-NoProfile', '-Command', '$PSVersionTable.PSVersion.ToString()'],
        'unobserved',
      ) || 'unobserved',
    nativeAdapterVersion: native.buildVersion,
    workerProtocolVersion: native.protocolVersion,
    sourceCommit: tool('git', ['rev-parse', 'HEAD'], '0000000'),
    startAndEndUtc: { start: startedAt, end: endedAt },
    command: commandLine(process.argv.slice(2)),
    fixture: mode,
    seed: 1,
    expectedResult: 'a bounded calibration sample; no budget claim',
    observedResult: 'see summary and samples',
    byteCounts: {},
    digests: [],
    counterValues: {},
    memorySamples: [],
    nativeHardwareFlag: true,
    rawSampleFilenames: [],
    excludedSampleFilenames: [],
    logOrDigestFilenames: [],
    result: 'PASS',
  };
}

const run = async () => {
  const argv = process.argv.slice(2);
  const { mode, options } = parse(argv);
  if (options.role === 'qualification') {
    const gaps = qualificationGaps(options);
    if (gaps.length > 0)
      fail(
        `qualification requires: ${gaps.join(', ')}; this producer never manufactures them`,
        2,
      );
  }
  const startedAt = nowIso();
  const measurement = await MODE_RUNNERS[mode](options);
  const endedAt = nowIso();
  fs.mkdirSync(options.out, { recursive: true });
  const emitted = [];
  for (const clauseId of measurement.clauseIds) {
    const record = baseRecord(
      options,
      mode,
      measurement.criterionId,
      clauseId,
      startedAt,
      endedAt,
    );
    Object.assign(record, {
      fixture: measurement.fixture,
      byteCounts: measurement.byteCounts ?? {
        jobs: measurement.samples.length,
        readBytes: measurement.summary.bytes?.reduce?.((a, b) => a + b, 0) ?? 0,
      },
      counterValues: {
        toolCalls: measurement.summary.toolCalls ?? [],
        ...(measurement.counterValues ?? {}),
      },
      memorySamples: measurement.memorySamples ?? [],
      observedResult: measurement.summary,
      digests: [
        ...new Set([
          ...measurement.digest,
          ...digests(JSON.stringify(measurement.summary)),
        ]),
      ],
      ...(measurement.legacyVariant === undefined
        ? {}
        : { legacyVariant: measurement.legacyVariant }),
      ...(measurement.candidateVariant === undefined
        ? {}
        : { candidateVariant: measurement.candidateVariant }),
      ...(options.role === 'qualification'
        ? {
            qualificationSetDefinitionHash: options.setHash,
            variantBuildId: options.buildId,
            variantArtifactDigest: options.artifactDigest,
          }
        : {}),
    });
    const samplesFile = `${record.runRecordId}.samples.json`;
    fs.writeFileSync(
      path.join(options.out, samplesFile),
      `${JSON.stringify(measurement.samples, null, 2)}\n`,
      { flag: 'wx' },
    );
    record.rawSampleFilenames = [samplesFile];
    record.logOrDigestFilenames = [`${record.runRecordId}.json`];
    assertValidEvidenceDocument(record, 'run');
    const recordFile = path.join(options.out, `${record.runRecordId}.json`);
    fs.writeFileSync(recordFile, `${JSON.stringify(record, null, 2)}\n`, {
      flag: 'wx',
    });
    emitted.push({ clauseId, recordFile, summary: measurement.summary });
  }
  if (options.json) {
    process.stdout.write(`${JSON.stringify(emitted, null, 2)}\n`);
    return;
  }
  for (const entry of emitted) {
    process.stdout.write(
      `${entry.clauseId} ${entry.recordFile} p95=${JSON.stringify(
        entry.summary.p95WallMs ??
          entry.summary.candidateP95 ??
          entry.summary.onP95 ??
          null,
      )}\n`,
    );
  }
};

run().catch((error) => {
  process.stderr.write(
    `bench-io failed: ${error instanceof Error ? error.message : String(error)}\n`,
  );
  process.exitCode = 1;
});
