/**
 * @license
 * Copyright 2025 Qwen
 * SPDX-License-Identifier: Apache-2.0
 */

import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { afterEach, describe, expect, it } from 'vitest';
import { configDefaults } from 'vitest/config';

import {
  EvidenceError,
  EvidenceStore,
  assertSafeId,
  assertSchemaSupported,
  canonicalJson,
  qualificationDefinitionHash,
  resolveRepoRoot,
  sha256Digest,
  validateEvidenceDocument,
} from './helpers/evidence.js';
import type {
  DispositionRecord,
  QualificationSetDraft,
  RunRecord,
} from './helpers/evidence.js';
import {
  auditWiring,
  compareCollection,
  normalizeCollected,
  readRunRecords,
} from '../../scripts/check-io-collection.mjs';

const HASH = `sha256:${'a'.repeat(64)}`;
const OTHER_HASH = `sha256:${'b'.repeat(64)}`;
const THIRD_HASH = `sha256:${'c'.repeat(64)}`;

type Json = Record<string, unknown>;

const temporaryDirectories: string[] = [];

function makeStore(): { store: EvidenceStore; root: string } {
  const root = fs.mkdtempSync(path.join(os.tmpdir(), 'node-repl-io-evidence-'));
  temporaryDirectories.push(root);
  return { store: new EvidenceStore(root), root };
}

afterEach(() => {
  while (temporaryDirectories.length > 0) {
    const directory = temporaryDirectories.pop();
    if (directory !== undefined) {
      fs.rmSync(directory, { recursive: true, force: true });
    }
  }
});

function runFixture(overrides: Json = {}): Json {
  return {
    recordType: 'run',
    runRecordId: 'cal-1',
    runId: 'run-1',
    attempt: 1,
    variantId: 'managed-node',
    criterionId: 'PERF-09',
    clauseId: 'PERF-09.1',
    clausePolicy: 'required-native',
    clauseDisposition: 'applicable',
    targetId: 'windows-x64',
    cohort: 'physical',
    repetitionId: 'rep-1',
    role: 'calibration',
    qualificationSetId: null,
    workloadId: 'soak',
    counterScope: 'aggregate-own-tree',
    osBuild: 'generic-os-build',
    architecture: 'x64',
    cpuClass: 'generic-cpu-class',
    storageClass: 'generic-ssd',
    libcOrAbi: 'none',
    nodeVersion: 'v22.0.0',
    rustAndCargoVersion: 'none',
    shellVersions: 'bash-5.2',
    nativeAdapterVersion: 'none',
    workerProtocolVersion: '1',
    sourceCommit: 'abcdef1',
    startAndEndUtc: {
      start: '2026-11-13T00:00:00Z',
      end: '2026-11-13T00:01:00Z',
    },
    command: 'node scripts/bench-io.mjs --memory-calibration',
    fixture: 'benchmarks/io-workloads.json',
    seed: 1,
    expectedResult: 'aggregate peak recorded',
    observedResult: 'aggregate peak recorded',
    byteCounts: { stdout: 1024 },
    digests: [HASH],
    counterValues: { peakBytes: 1024 },
    memorySamples: [1024, 1024],
    nativeHardwareFlag: true,
    rawSampleFilenames: ['samples/rep-1.csv'],
    excludedSampleFilenames: [],
    logOrDigestFilenames: ['logs/run.log'],
    result: 'PASS',
    ...overrides,
  };
}

function expectValid(
  document: unknown,
  kind: 'run' | 'disposition' | 'qualification-set',
): void {
  expect(validateEvidenceDocument(document, kind)).toEqual([]);
}

function expectError(
  document: unknown,
  kind: 'run' | 'disposition' | 'qualification-set',
  fragment: string,
): void {
  const errors = validateEvidenceDocument(document, kind);
  expect(errors.join('\n')).toContain(fragment);
}

function record(store: EvidenceStore, overrides: Json) {
  return store.writeRunRecord(runFixture(overrides) as unknown as RunRecord);
}

function setDraft(
  store: EvidenceStore,
  overrides: Json = {},
): QualificationSetDraft {
  const calibrationId =
    (overrides['calibrationRecordId'] as string | undefined) ?? 'cal-1';
  delete overrides['calibrationRecordId'];
  const calibrationDigest = sha256Digest(
    fs.readFileSync(store.runRecordPath(calibrationId)),
  );
  return {
    recordType: 'qualification-set',
    qualificationSetId: 'qs-1',
    frozenAt: '2026-11-13T01:00:00Z',
    appendOnly: true,
    targetId: 'windows-x64',
    cohort: 'physical',
    criterionIds: ['PERF-09'],
    workloadManifestHash: HASH,
    budgetManifestHash: OTHER_HASH,
    variants: [
      {
        variantId: 'managed-node',
        role: 'qualification',
        sourceCommit: 'abcdef1',
        buildId: 'build-1',
        artifactDigest: HASH,
      },
    ],
    requiredSlots: [
      {
        requiredSlotId: 'slot-node-rep1',
        variantId: 'managed-node',
        criterionId: 'PERF-09',
        clauseId: 'PERF-09.1',
        targetId: 'windows-x64',
        cohort: 'physical',
        repetitionId: 'rep-1',
        workloadId: 'soak',
      },
    ],
    calibrationRecords: [
      { runRecordId: calibrationId, digest: calibrationDigest },
    ],
    environmentalInvalidationRules: [
      {
        ruleId: 'host-sleep',
        description: 'The host suspended during the trial.',
      },
      {
        ruleId: 'clock-jump',
        description: 'The system clock stepped during the trial.',
      },
    ],
    ...(overrides as Partial<QualificationSetDraft>),
  };
}

function qualificationRecord(store: EvidenceStore, overrides: Json = {}): Json {
  const setId =
    (overrides['qualificationSetId'] as string | undefined) ?? 'qs-1';
  const variantId =
    (overrides['variantId'] as string | undefined) ?? 'managed-node';
  let definitionHash = HASH;
  let budgetHash = HASH;
  let sourceCommit = 'abcdef1';
  let buildId = 'build-1';
  let artifactDigest = HASH;
  try {
    const set = store.readQualificationSet(setId);
    definitionHash = set.definitionHash;
    budgetHash = set.budgetManifestHash;
    const variant = set.variants.find((entry) => entry.variantId === variantId);
    if (variant !== undefined) {
      sourceCommit = variant.sourceCommit;
      buildId = variant.buildId;
      artifactDigest = variant.artifactDigest;
    }
  } catch {
    // The store must report a missing set itself; keep placeholder bindings.
  }
  return runFixture({
    runRecordId: 'qual-1',
    role: 'qualification',
    qualificationSetId: setId,
    qualificationSetDefinitionHash: definitionHash,
    sourceCommit,
    variantBuildId: buildId,
    variantArtifactDigest: artifactDigest,
    frozenBudgetHash: budgetHash,
    frozenAt: '2026-11-13T01:00:00Z',
    ...overrides,
  });
}

function writeObservation(
  store: EvidenceStore,
  disposition: Json,
  overrides: Json = {},
): string {
  const observation = {
    recordType: 'environmental-observation',
    observationRecordId: `obs-${String(disposition['dispositionRecordId'])}`,
    ruleId: disposition['ruleId'],
    qualificationSetId: disposition['qualificationSetId'],
    runRecordId: disposition['runRecordId'],
    criterionId: disposition['criterionId'],
    clauseId: disposition['clauseId'],
    targetId: disposition['targetId'],
    cohort: disposition['cohort'],
    role: disposition['role'],
    variantId: disposition['variantId'],
    repetitionId: disposition['repetitionId'],
    attempt: 1,
    observedAt: '2026-11-13T02:30:00Z',
    observer: 'os-power-event-log',
    detail: 'Host suspended between start and the first sample.',
    ...overrides,
  };
  return store.writeEnvironmentalObservation(
    observation as unknown as Parameters<
      EvidenceStore['writeEnvironmentalObservation']
    >[0],
  ).digest;
}

function dispositionRecord(
  store: EvidenceStore | null,
  overrides: Json = {},
): Json {
  const base = {
    recordType: 'disposition',
    dispositionRecordId: 'disp-1',
    runRecordId: 'qual-fail',
    criterionId: 'PERF-09',
    clauseId: 'PERF-09.1',
    targetId: 'windows-x64',
    cohort: 'physical',
    role: 'qualification',
    variantId: 'managed-node',
    repetitionId: 'rep-1',
    qualificationSetId: 'qs-1',
    requiredSlotId: 'slot-node-rep1',
    disposition: 'invalid-environmental',
    ruleId: 'host-sleep',
    reason: 'The host suspended between start and the first sample.',
    replacementRunRecordId: 'qual-replacement',
    recordedAt: '2026-11-13T02:00:00Z',
    ...overrides,
  };
  if (overrides['evidenceDigests'] !== undefined) {
    return base;
  }
  return {
    ...base,
    evidenceDigests: [store === null ? HASH : writeObservation(store, base)],
  };
}

describe('TEST-01.1 evidence infrastructure', () => {
  it('accepts a complete run record and names the missing required field', () => {
    expectValid(runFixture(), 'run');
    const incomplete = runFixture();
    delete incomplete['observedResult'];
    expectError(incomplete, 'run', 'missing required field observedResult');
  });

  it('rejects unknown cohort, role, policy, disposition and result values', () => {
    expectError(runFixture({ cohort: 'emulated' }), 'run', '$.cohort');
    expectError(runFixture({ role: 'trial' }), 'run', '$.role');
    expectError(
      runFixture({ clausePolicy: 'optional' }),
      'run',
      '$.clausePolicy',
    );
    expectError(
      runFixture({ clauseDisposition: 'skipped' }),
      'run',
      '$.clauseDisposition',
    );
    expectError(runFixture({ result: 'PASSED' }), 'run', '$.result');
  });

  it('requires a frozen qualification set binding for qualification records', () => {
    const unbound = runFixture({
      role: 'qualification',
      qualificationSetId: null,
    });
    const errors = validateEvidenceDocument(unbound, 'run').join('\n');
    expect(errors).toContain('qualificationSetId');
    expect(errors).toContain('qualificationSetDefinitionHash');
  });

  it('enforces cohort, PERF-10 and frozen-budget conditional fields', () => {
    const vm = runFixture({ cohort: 'vm-native' });
    const vmErrors = validateEvidenceDocument(vm, 'run').join('\n');
    expect(vmErrors).toContain('hypervisor');
    expect(vmErrors).toContain('guestBuild');
    expectValid(
      { ...vm, hypervisor: 'generic-hypervisor', guestBuild: 'generic-guest' },
      'run',
    );

    expectError(runFixture({ criterionId: 'PERF-10' }), 'run', 'legacyVariant');
    expectError(
      runFixture({ role: 'qualification', criterionId: 'PERF-07' }),
      'run',
      'frozenBudgetHash',
    );
  });

  it('rejects a malformed UTC instant instead of only checking shape', () => {
    expectError(
      runFixture({
        startAndEndUtc: {
          start: '2026-13-45T99:99:99Z',
          end: '2026-11-13T00:01:00Z',
        },
      }),
      'run',
      'does not match',
    );
    expectError(runFixture({ attempt: 1.5 }), 'run', 'expected type integer');
  });

  it('refuses a PASS record that carries no evidence digest', () => {
    expectError(runFixture({ digests: [] }), 'run', 'fewer than minItems 1');
  });

  it('keeps the run record open and the disposition and set shapes closed', () => {
    expectValid(runFixture({ extraObservation: 'allowed' }), 'run');
    expectError(
      { ...dispositionRecord(null, {}), extra: 1 },
      'disposition',
      'unexpected field extra',
    );
    const draft = {
      recordType: 'qualification-set',
      qualificationSetId: 'qs-1',
      definitionHash: HASH,
      frozenAt: '2026-11-13T01:00:00Z',
      appendOnly: true,
      targetId: 'windows-x64',
      cohort: 'physical',
      criterionIds: ['PERF-09'],
      workloadManifestHash: HASH,
      budgetManifestHash: OTHER_HASH,
      variants: [
        {
          variantId: 'managed-node',
          role: 'qualification',
          sourceCommit: 'abcdef1',
          buildId: 'build-1',
          artifactDigest: HASH,
        },
      ],
      requiredSlots: [
        {
          requiredSlotId: 'slot-node-rep1',
          variantId: 'managed-node',
          criterionId: 'PERF-09',
          clauseId: 'PERF-09.1',
          targetId: 'windows-x64',
          cohort: 'physical',
          repetitionId: 'rep-1',
        },
      ],
      calibrationRecords: [{ runRecordId: 'cal-1', digest: HASH }],
      environmentalInvalidationRules: [
        { ruleId: 'host-sleep', description: 'The host suspended.' },
      ],
      extra: true,
    };
    expectError(draft, 'qualification-set', 'unexpected field extra');
  });

  it('creates run records exclusively and leaves the original bytes intact', () => {
    const { store } = makeStore();
    const first = record(store, {});
    const before = fs.readFileSync(first.path, 'utf8');
    let collision: unknown;
    try {
      record(store, {});
    } catch (error) {
      collision = error;
    }
    expect(collision).toBeInstanceOf(EvidenceError);
    expect((collision as EvidenceError).code).toBe('EVIDENCE_COLLISION');
    expect(fs.readFileSync(first.path, 'utf8')).toBe(before);
    expect(Object.keys(store.readManifest().entries)).toEqual(['cal-1']);
    expect(store.listRunRecordIds()).toEqual(['cal-1']);
  });

  it('rejects identifiers that could escape the evidence root', () => {
    expect(() => assertSafeId('../escape', 'runRecordId')).toThrow(
      EvidenceError,
    );
    expect(() => assertSafeId('a/b', 'runRecordId')).toThrow(EvidenceError);
    expect(() => assertSafeId('..', 'runRecordId')).toThrow(EvidenceError);
    expect(() => assertSafeId('manifest', 'runRecordId')).toThrow(
      EvidenceError,
    );
    const { store } = makeStore();
    expect(() => store.runRecordPath('..\\escape')).toThrow(EvidenceError);
  });

  it('maps every run dimension in the manifest and reports unlisted records', () => {
    const { store } = makeStore();
    record(store, { runRecordId: 'cal-1', attempt: 1 });
    record(store, { runRecordId: 'cal-2', attempt: 2 });
    const manifest = store.readManifest();
    expect(Object.keys(manifest.entries).sort()).toEqual(['cal-1', 'cal-2']);
    expect(manifest.entries['cal-1']).toEqual({
      criterionId: 'PERF-09',
      clauseId: 'PERF-09.1',
      targetId: 'windows-x64',
      cohort: 'physical',
      role: 'calibration',
      variantId: 'managed-node',
      repetitionId: 'rep-1',
      qualificationSetId: null,
      runId: 'run-1',
      attempt: 1,
    });
    const manifestFile = path.join(store.root, 'manifest.json');
    const truncated = store.readManifest();
    delete truncated.entries['cal-2'];
    fs.writeFileSync(manifestFile, `${JSON.stringify(truncated, null, 2)}\n`);
    expect(store.manifestGaps()).toEqual(['cal-2']);
    expect(store.rebuildManifest().entries['cal-2']).toBeDefined();
    expect(store.manifestGaps()).toEqual([]);
  });

  it('refuses qualification records without a matching frozen set', () => {
    const { store } = makeStore();
    record(store, {});
    const unbound = qualificationRecord(store, {
      qualificationSetId: 'qs-missing',
    });
    expect(() => store.writeRunRecord(unbound as unknown as RunRecord)).toThrow(
      /no frozen qualification set/,
    );
    store.freezeQualificationSet(setDraft(store));
    const wrongHash = qualificationRecord(store, {
      qualificationSetDefinitionHash: OTHER_HASH,
    });
    expect(() =>
      store.writeRunRecord(wrongHash as unknown as RunRecord),
    ).toThrow(/binds/);
    const bound = qualificationRecord(store, {});
    expect(store.writeRunRecord(bound as unknown as RunRecord).entry.role).toBe(
      'qualification',
    );
  });

  it('freezes a qualification set immutably and detects tampering', () => {
    const { store } = makeStore();
    record(store, {});
    const draft = setDraft(store);
    const frozen = store.freezeQualificationSet(draft);
    expect(frozen.definitionHash).toBe(qualificationDefinitionHash(draft));
    expect(() => store.freezeQualificationSet(draft)).toThrow(
      /refusing to overwrite/,
    );
    expect(store.readQualificationSet('qs-1').definitionHash).toBe(
      frozen.definitionHash,
    );
    const file = path.join(store.qualificationSetsDirectory, 'qs-1.json');
    const tampered = JSON.parse(fs.readFileSync(file, 'utf8')) as Json;
    tampered['frozenAt'] = '2026-11-13T09:00:00Z';
    fs.writeFileSync(file, `${JSON.stringify(tampered, null, 2)}\n`);
    expect(() => store.readQualificationSet('qs-1')).toThrow(
      /no longer matches its definitionHash/,
    );
  });

  it('refuses a set whose calibration digest does not match the record', () => {
    const { store } = makeStore();
    record(store, {});
    const draft = setDraft(store);
    draft.calibrationRecords = [{ runRecordId: 'cal-1', digest: OTHER_HASH }];
    expect(() => store.freezeQualificationSet(draft)).toThrow(/not the frozen/);
  });

  it('appends a disposition without touching the record it evaluates', () => {
    const { store } = makeStore();
    record(store, {});
    store.freezeQualificationSet(setDraft(store));
    const failed = qualificationRecord(store, {
      runRecordId: 'qual-fail',
      result: 'FAIL',
      digests: [],
    });
    const failedWrite = store.writeRunRecord(failed as unknown as RunRecord);
    const replacement = qualificationRecord(store, {
      runRecordId: 'qual-replacement',
      attempt: 2,
      result: 'PASS',
    });
    store.writeRunRecord(replacement as unknown as RunRecord);
    const before = fs.readFileSync(failedWrite.path, 'utf8');
    const appended = store.writeDisposition(
      dispositionRecord(store) as unknown as DispositionRecord,
    );
    expect(fs.readFileSync(failedWrite.path, 'utf8')).toBe(before);
    expect(fs.existsSync(appended.path)).toBe(true);
    expect(store.listDispositions()).toHaveLength(1);
    expect(() =>
      store.writeDisposition(
        dispositionRecord(store, {
          dispositionRecordId: 'disp-2',
        }) as unknown as DispositionRecord,
      ),
    ).toThrow(/already has disposition/);
    expect(() =>
      store.writeDisposition(
        dispositionRecord(store, {
          dispositionRecordId: 'disp-3',
        }) as unknown as DispositionRecord,
      ),
    ).toThrow(/already has disposition/);
    const ledger = store.qualificationLedger('qs-1');
    expect(
      ledger.slots[0]?.attempts.map((attempt) => attempt.excluded),
    ).toEqual([true, false]);
    expect(ledger.overall).toBe('PASS');
  });

  it('rejects dispositions with an undefined rule or a mismatched replacement', () => {
    const { store } = makeStore();
    record(store, {});
    store.freezeQualificationSet(setDraft(store));
    store.writeRunRecord(
      qualificationRecord(store, {
        runRecordId: 'qual-fail',
        result: 'FAIL',
        digests: [],
      }) as unknown as RunRecord,
    );
    store.writeRunRecord(
      qualificationRecord(store, {
        runRecordId: 'qual-replacement',
        attempt: 2,
      }) as unknown as RunRecord,
    );
    expect(() =>
      store.writeDisposition(
        dispositionRecord(store, {
          ruleId: 'invented',
        }) as unknown as DispositionRecord,
      ),
    ).toThrow(/not predefined/);
    expect(() =>
      store.writeDisposition(
        dispositionRecord(store, {
          replacementRunRecordId: 'cal-1',
        }) as unknown as DispositionRecord,
      ),
    ).toThrow(/same required slot/);
    expect(() =>
      store.writeDisposition(
        dispositionRecord(store, {
          runRecordId: 'missing-record',
        }) as unknown as DispositionRecord,
      ),
    ).toThrow(/no run record missing-record/);
  });

  it('keeps a valid FAIL blocking even after a later PASS attempt', () => {
    const { store } = makeStore();
    record(store, {});
    store.freezeQualificationSet(setDraft(store));
    store.writeRunRecord(
      qualificationRecord(store, {
        runRecordId: 'qual-fail',
        attempt: 1,
        result: 'FAIL',
        digests: [],
      }) as unknown as RunRecord,
    );
    store.writeRunRecord(
      qualificationRecord(store, {
        runRecordId: 'qual-pass',
        attempt: 2,
        result: 'PASS',
      }) as unknown as RunRecord,
    );
    const ledger = store.qualificationLedger('qs-1');
    expect(ledger.overall).toBe('FAIL');
    expect(ledger.counts.failed).toBe(1);
    expect(ledger.counts.attempts).toBe(2);
    expect(ledger.slots[0]?.status).toBe('FAIL');
    expect(ledger.slots[0]?.attempts).toHaveLength(2);
  });

  it('blocks a set with a missing required slot instead of scoring the rest', () => {
    const { store } = makeStore();
    record(store, {});
    const draft = setDraft(store);
    draft.requiredSlots = [
      ...draft.requiredSlots,
      {
        requiredSlotId: 'slot-node-rep2',
        variantId: 'managed-node',
        criterionId: 'PERF-09',
        clauseId: 'PERF-09.1',
        targetId: 'windows-x64',
        cohort: 'physical',
        repetitionId: 'rep-2',
        workloadId: 'soak',
      },
    ];
    store.freezeQualificationSet(draft);
    store.writeRunRecord(
      qualificationRecord(store, {}) as unknown as RunRecord,
    );
    const ledger = store.qualificationLedger('qs-1');
    expect(ledger.overall).toBe('BLOCKED');
    expect(ledger.counts.missing).toBe(1);
    expect(ledger.slots.map((slot) => slot.status)).toEqual([
      'PASS',
      'MISSING',
    ]);
  });

  it('reports paired exclusions that rely on different rules', () => {
    const { store } = makeStore();
    record(store, {});
    const draft = setDraft(store);
    draft.variants = [
      ...draft.variants,
      {
        variantId: 'native',
        role: 'qualification',
        sourceCommit: 'abcdef1',
        buildId: 'build-2',
        artifactDigest: OTHER_HASH,
      },
    ];
    draft.requiredSlots = [
      draft.requiredSlots[0]!,
      {
        requiredSlotId: 'slot-native-rep1',
        variantId: 'native',
        criterionId: 'PERF-09',
        clauseId: 'PERF-09.1',
        targetId: 'windows-x64',
        cohort: 'physical',
        repetitionId: 'rep-1',
        workloadId: 'soak',
      },
    ];
    store.freezeQualificationSet(draft);
    for (const [variantId, suffix] of [
      ['managed-node', 'node'],
      ['native', 'native'],
    ] as const) {
      store.writeRunRecord(
        qualificationRecord(store, {
          runRecordId: `fail-${suffix}`,
          variantId,
          result: 'FAIL',
          digests: [],
        }) as unknown as RunRecord,
      );
      store.writeRunRecord(
        qualificationRecord(store, {
          runRecordId: `replacement-${suffix}`,
          variantId,
          attempt: 2,
        }) as unknown as RunRecord,
      );
    }
    store.writeDisposition(
      dispositionRecord(store, {
        dispositionRecordId: 'disp-node',
        runRecordId: 'fail-node',
        variantId: 'managed-node',
        requiredSlotId: 'slot-node-rep1',
        replacementRunRecordId: 'replacement-node',
        ruleId: 'host-sleep',
      }) as unknown as DispositionRecord,
    );
    store.writeDisposition(
      dispositionRecord(store, {
        dispositionRecordId: 'disp-native',
        runRecordId: 'fail-native',
        variantId: 'native',
        requiredSlotId: 'slot-native-rep1',
        replacementRunRecordId: 'replacement-native',
        ruleId: 'clock-jump',
      }) as unknown as DispositionRecord,
    );
    const ledger = store.qualificationLedger('qs-1');
    expect(ledger.findings.join('\n')).toContain('different rules');
    expect(ledger.overall).toBe('BLOCKED');
  });

  it('reports exact missing and extra cases against a declared plan', () => {
    const plan = {
      cases: [
        {
          caseId: 'AAA-01.1',
          criterionId: 'AAA-01',
          clauseId: 'AAA-01.1',
          clausePolicy: 'required-native',
          targets: ['windows-x64'],
          state: 'implemented',
          producer: {
            type: 'vitest',
            selectors: [
              { file: 'tests/io/evidence.test.ts', namePrefix: 'AAA-01.1' },
            ],
          },
          evidence: ['run-record.json'],
        },
        {
          caseId: 'AAA-02.1',
          criterionId: 'AAA-02',
          clauseId: 'AAA-02.1',
          clausePolicy: 'required-native',
          targets: ['windows-x64'],
          state: 'planned',
          producer: {
            type: 'vitest',
            selectors: [
              { file: 'tests/io/future.test.ts', namePrefix: 'AAA-02.1' },
            ],
          },
          evidence: ['run-record.json'],
        },
        {
          caseId: 'AAA-03.1',
          criterionId: 'AAA-03',
          clauseId: 'AAA-03.1',
          clausePolicy: 'required-native',
          targets: ['windows-x64'],
          state: 'planned',
          producer: { type: 'script', command: 'node scripts/bench-io.mjs' },
          evidence: ['run-record.json'],
        },
      ],
    };
    const matched = compareCollection({
      plan,
      collected: [
        { file: 'tests/io/evidence.test.ts', name: 'AAA-01.1 works' },
      ],
    });
    expect(matched.ok).toBe(true);
    expect(matched.scriptCases).toBe(1);

    const missing = compareCollection({
      plan,
      collected: [
        { file: 'tests/io/evidence.test.ts', name: 'AAA-09.9 unrelated' },
      ],
    });
    expect(missing.ok).toBe(false);
    expect(missing.missing).toEqual([
      {
        caseId: 'AAA-01.1',
        file: 'tests/io/evidence.test.ts',
        namePrefix: 'AAA-01.1',
        state: 'implemented',
      },
    ]);
    expect(missing.extra).toEqual([]);
    expect(missing.unregistered).toEqual([
      { file: 'tests/io/evidence.test.ts', name: 'AAA-09.9 unrelated' },
    ]);

    const stray = compareCollection({
      plan,
      collected: [
        { file: 'tests/io/undeclared.test.ts', name: 'AAA-01.1 works' },
      ],
    });
    expect(stray.extra).toEqual([
      { file: 'tests/io/undeclared.test.ts', name: 'AAA-01.1 works' },
    ]);
    expect(stray.ok).toBe(false);

    const prefixBleed = compareCollection({
      plan,
      collected: [
        {
          file: 'tests/io/evidence.test.ts',
          name: 'AAA-01.10 not the same case',
        },
      ],
    });
    expect(prefixBleed.missing.map((entry) => entry.caseId)).toEqual([
      'AAA-01.1',
    ]);
    expect(prefixBleed.unregistered).toHaveLength(1);

    const zero = compareCollection({ plan, collected: [] });
    expect(zero.zeroCollection).toBe(true);
    expect(zero.ok).toBe(false);

    const incomplete = compareCollection({
      plan,
      collected: [
        { file: 'tests/io/evidence.test.ts', name: 'AAA-01.1 works' },
      ],
      requireComplete: true,
    });
    expect(incomplete.ok).toBe(false);
    expect(incomplete.future).toEqual(['AAA-02.1']);

    const stale = compareCollection({
      plan,
      collected: [
        { file: 'tests/io/evidence.test.ts', name: 'AAA-01.1 works' },
        { file: 'tests/io/future.test.ts', name: 'AAA-02.1 arrived' },
      ],
    });
    expect(stale.ok).toBe(true);
    expect(stale.staleState).toEqual(['AAA-02.1']);
  });

  it('normalizes collected file paths to package-relative POSIX form', () => {
    const normalized = normalizeCollected([
      {
        file: path.join(
          resolveRepoRoot(),
          'packages',
          'node-repl',
          'tests',
          'io',
          'evidence.test.ts',
        ),
        name: 'x',
      },
    ]);
    expect(normalized).toEqual([
      { file: 'tests/io/evidence.test.ts', name: 'x' },
    ]);
    expect(canonicalJson({ b: 1, a: [2] })).toBe('{"a":[2],"b":1}');
  });

  it('keeps integration collection fatal and never vacuously passing', async () => {
    const configModule = await import('../../vitest.io.config.js');
    const test = configModule.default.test ?? {};
    expect(test.include).toEqual(['tests/io/**/*.test.ts']);
    expect(test.exclude).toEqual([
      ...configDefaults.exclude,
      'dist/**',
      process.platform === 'win32'
        ? '**/*.posix.test.ts'
        : '**/*.win32.test.ts',
    ]);
    expect(test.passWithNoTests).toBe(false);
    expect(test.dangerouslyIgnoreUnhandledErrors).toBe(false);
    const ioConfig = JSON.parse(
      fs.readFileSync(
        path.join(
          resolveRepoRoot(),
          'packages',
          'node-repl',
          'tsconfig.io.json',
        ),
        'utf8',
      ),
    ) as Json;
    const compilerOptions = ioConfig['compilerOptions'] as Json;
    expect(compilerOptions['noEmit']).toBe(true);
    expect(compilerOptions['rootDir']).toBeUndefined();
    expect(ioConfig['include']).toEqual(
      expect.arrayContaining(['tests/io/**/*.ts']),
    );
    expect(
      validateEvidenceDocument(runFixture({ digests: [''] }), 'run').join('\n'),
    ).toContain('shorter than minLength 1');
    expectValid(runFixture(), 'run');
  });

  it('refuses a qualification trial that fills no frozen slot', () => {
    const { store } = makeStore();
    record(store, {});
    store.freezeQualificationSet(setDraft(store));
    const offSlot = qualificationRecord(store, { repetitionId: 'rep-9' });
    expect(() => store.writeRunRecord(offSlot as unknown as RunRecord)).toThrow(
      /fills 0 required slots/,
    );
  });

  it('refuses a set variant that no required slot exercises', () => {
    const { store } = makeStore();
    record(store, {});
    const draft = setDraft(store);
    draft.variants = [
      ...draft.variants,
      {
        variantId: 'native',
        role: 'qualification',
        sourceCommit: 'abcdef1',
        buildId: 'build-2',
        artifactDigest: OTHER_HASH,
      },
    ];
    expect(() => store.freezeQualificationSet(draft)).toThrow(
      /has no required slot/,
    );
  });

  it('re-validates an immutable record when it is read back', () => {
    const { store } = makeStore();
    const written = record(store, {});
    const onDisk = JSON.parse(fs.readFileSync(written.path, 'utf8')) as Json;
    delete onDisk['observedResult'];
    fs.writeFileSync(written.path, `${JSON.stringify(onDisk, null, 2)}\n`);
    expect(() => store.readRunRecord('cal-1')).toThrow(
      /missing required field observedResult/,
    );
  });

  it('rejects a malformed aggregate manifest instead of silently resetting it', () => {
    const { store } = makeStore();
    record(store, {});
    fs.writeFileSync(
      path.join(store.root, 'manifest.json'),
      JSON.stringify({ entries: {} }),
    );
    expect(() => store.readManifest()).toThrow(/malformed/);
  });

  it('rejects closed-shape fields that only exist on Object.prototype', () => {
    for (const name of [
      'constructor',
      'toString',
      'hasOwnProperty',
      'valueOf',
      '__proto__',
    ]) {
      const document: Json = { ...dispositionRecord(null, {}) };
      Object.defineProperty(document, name, {
        value: 'smuggled',
        enumerable: true,
        configurable: true,
      });
      expectError(document, 'disposition', `unexpected field ${name}`);
    }
  });

  it('refuses schema keywords whose values are malformed', () => {
    expect(() =>
      assertSchemaSupported({ type: 'string', enum: 'PASS' }),
    ).toThrow(/enum .* non-empty array/);
    expect(() =>
      assertSchemaSupported({ type: 'string', required: 'x' }),
    ).toThrow(/required .* array of strings/);
    expect(() =>
      assertSchemaSupported({ type: 'string', minItems: '3' }),
    ).toThrow(/minItems .* number/);
    expect(() => assertSchemaSupported({ type: 'strng' })).toThrow(
      /type .* JSON types/,
    );
    expect(() => assertSchemaSupported({ type: 'string', pattern: 3 })).toThrow(
      /pattern .* string/,
    );
  });

  it('reserves the manifest file name so a record id cannot brick the index', () => {
    expect(() => assertSafeId('manifest.json', 'runRecordId')).toThrow(
      /reserved/,
    );
  });

  it('rejects a frozen set whose criteria no slot exercises', () => {
    const { store } = makeStore();
    record(store, {});
    const draft = setDraft(store);
    draft.criterionIds = ['PERF-09', 'PERF-07'];
    expect(() => store.freezeQualificationSet(draft)).toThrow(
      /has no required slot/,
    );
  });

  it('reports UNQUALIFIED separately from BLOCKED', () => {
    const { store } = makeStore();
    record(store, {});
    store.freezeQualificationSet(setDraft(store));
    store.writeRunRecord(
      qualificationRecord(store, {
        runRecordId: 'qual-unq',
        result: 'UNQUALIFIED',
      }) as unknown as RunRecord,
    );
    const ledger = store.qualificationLedger('qs-1');
    expect(ledger.slots[0]?.status).toBe('UNQUALIFIED');
    expect(ledger.overall).toBe('UNQUALIFIED');
  });

  it('marks a not-applicable clause that reports PASS as invalid', () => {
    expectError(
      runFixture({ clauseDisposition: 'not-applicable', result: 'PASS' }),
      'run',
      '$.result',
    );
    expectValid(
      runFixture({ clauseDisposition: 'not-applicable', result: 'BLOCKED' }),
      'run',
    );
  });

  it('refuses to exclude only one side of a paired comparison', () => {
    const { store } = makeStore();
    record(store, {});
    const draft = setDraft(store);
    draft.variants = [
      ...draft.variants,
      {
        variantId: 'native',
        role: 'qualification',
        sourceCommit: 'abcdef1',
        buildId: 'build-2',
        artifactDigest: OTHER_HASH,
      },
    ];
    draft.requiredSlots = [
      draft.requiredSlots[0]!,
      {
        requiredSlotId: 'slot-native-rep1',
        variantId: 'native',
        criterionId: 'PERF-09',
        clauseId: 'PERF-09.1',
        targetId: 'windows-x64',
        cohort: 'physical',
        repetitionId: 'rep-1',
        workloadId: 'soak',
      },
    ];
    store.freezeQualificationSet(draft);
    store.writeRunRecord(
      qualificationRecord(store, {
        runRecordId: 'fail-node',
        result: 'FAIL',
        digests: [],
      }) as unknown as RunRecord,
    );
    store.writeRunRecord(
      qualificationRecord(store, {
        runRecordId: 'replacement-node',
        attempt: 2,
      }) as unknown as RunRecord,
    );
    store.writeRunRecord(
      qualificationRecord(store, {
        runRecordId: 'pass-native',
        variantId: 'native',
      }) as unknown as RunRecord,
    );
    store.writeDisposition(
      dispositionRecord(store, {
        runRecordId: 'fail-node',
        requiredSlotId: 'slot-node-rep1',
        replacementRunRecordId: 'replacement-node',
      }) as unknown as DispositionRecord,
    );
    const ledger = store.qualificationLedger('qs-1');
    expect(ledger.findings.join('\n')).toContain('have no matched attempt');
    expect(ledger.overall).toBe('BLOCKED');
  });

  it('refuses a disposition citing evidence that resolves to nothing', () => {
    const { store } = makeStore();
    record(store, {});
    store.freezeQualificationSet(setDraft(store));
    store.writeRunRecord(
      qualificationRecord(store, {
        runRecordId: 'qual-fail',
        result: 'FAIL',
        digests: [],
      }) as unknown as RunRecord,
    );
    store.writeRunRecord(
      qualificationRecord(store, {
        runRecordId: 'qual-replacement',
        attempt: 2,
      }) as unknown as RunRecord,
    );
    expect(() =>
      store.writeDisposition(
        dispositionRecord(store, {
          evidenceDigests: [`sha256:${'0'.repeat(64)}`],
        }) as unknown as DispositionRecord,
      ),
    ).toThrow(/cites no environmental observation/);
  });

  it('notices a record whose role or set no longer matches the manifest', () => {
    const { store } = makeStore();
    record(store, {});
    store.freezeQualificationSet(setDraft(store));
    const failed = store.writeRunRecord(
      qualificationRecord(store, {
        runRecordId: 'qual-fail',
        result: 'FAIL',
        digests: [],
      }) as unknown as RunRecord,
    );
    store.writeRunRecord(
      qualificationRecord(store, {
        runRecordId: 'qual-pass',
        attempt: 2,
      }) as unknown as RunRecord,
    );
    expect(store.qualificationLedger('qs-1').overall).toBe('FAIL');
    const tampered = JSON.parse(fs.readFileSync(failed.path, 'utf8')) as Json;
    tampered['role'] = 'calibration';
    tampered['qualificationSetId'] = null;
    delete tampered['qualificationSetDefinitionHash'];
    fs.writeFileSync(failed.path, `${JSON.stringify(tampered, null, 2)}\n`);
    const ledger = store.qualificationLedger('qs-1');
    expect(ledger.findings.join('\n')).toContain('no longer matches');
    expect(ledger.overall).not.toBe('PASS');
  });

  it('notices a deleted record and refuses to erase its manifest entry', () => {
    const { store } = makeStore();
    record(store, {});
    store.freezeQualificationSet(setDraft(store));
    const failed = store.writeRunRecord(
      qualificationRecord(store, {
        runRecordId: 'qual-fail',
        result: 'FAIL',
        digests: [],
      }) as unknown as RunRecord,
    );
    store.writeRunRecord(
      qualificationRecord(store, {
        runRecordId: 'qual-pass',
        attempt: 2,
      }) as unknown as RunRecord,
    );
    fs.rmSync(path.dirname(failed.path), { recursive: true, force: true });
    const ledger = store.qualificationLedger('qs-1');
    expect(ledger.findings.join('\n')).toContain('record file is gone');
    expect(ledger.overall).not.toBe('PASS');
    expect(() => store.rebuildManifest()).toThrow(/refusing to rebuild/);
    expect(
      store.rebuildManifest({ dropMissing: true }).entries['qual-fail'],
    ).toBeUndefined();
  });

  it('refuses before creating a record the manifest already indexes', () => {
    const { store } = makeStore();
    store.rebuildManifest();
    const manifestFile = path.join(store.root, 'manifest.json');
    const seeded = store.readManifest();
    seeded.entries['ghost'] = {
      criterionId: 'PERF-09',
      clauseId: 'PERF-09.1',
      targetId: 'windows-x64',
      cohort: 'physical',
      role: 'calibration',
      variantId: 'managed-node',
      repetitionId: 'rep-1',
      qualificationSetId: null,
      runId: 'run-1',
      attempt: 1,
    };
    fs.writeFileSync(manifestFile, `${JSON.stringify(seeded, null, 2)}\n`);
    expect(() => record(store, { runRecordId: 'ghost' })).toThrow(
      /already maps ghost/,
    );
    expect(fs.existsSync(store.runRecordPath('ghost'))).toBe(false);
  });

  describe('script-produced cases in a complete collection', () => {
    const plan = {
      cases: [
        {
          caseId: 'AAA-01.1',
          criterionId: 'AAA-01',
          clauseId: 'AAA-01.1',
          clausePolicy: 'required-native',
          targets: ['windows-x64'],
          state: 'implemented',
          producer: {
            type: 'vitest',
            selectors: [
              { file: 'tests/io/evidence.test.ts', namePrefix: 'AAA-01.1' },
            ],
          },
          evidence: ['run-record.json'],
        },
        {
          caseId: 'PERF-09.1',
          criterionId: 'PERF-09',
          clauseId: 'PERF-09.1',
          clausePolicy: 'required-native',
          targets: ['windows-x64', 'linux-glibc-x64'],
          state: 'planned',
          producer: { type: 'script', command: 'node scripts/bench-io.mjs' },
          evidence: ['run-record.json'],
        },
      ],
    };
    const collected = [
      { file: 'tests/io/evidence.test.ts', name: 'AAA-01.1 works' },
    ];

    function complete(root: string, hostTarget = 'windows-x64') {
      const store = new EvidenceStore(root);
      const runEvidence = readRunRecords({
        root,
        validate: (document: unknown) => {
          try {
            store.validateRunRecord(document as RunRecord);
            return [];
          } catch (error) {
            return [(error as Error).message];
          }
        },
      });
      return compareCollection({
        plan,
        collected,
        requireComplete: true,
        hostPlatform: 'win32',
        hostTarget,
        runEvidence,
      });
    }

    it('keeps a script case missing when no run record exists', () => {
      const { root } = makeStore();
      expect(compareCollection({ plan, collected }).ok).toBe(true);
      const result = complete(root);
      expect(result.ok).toBe(false);
      expect(result.scriptEvidence).toEqual([]);
      expect(result.missingProducers).toEqual([
        {
          caseId: 'PERF-09.1',
          command: 'node scripts/bench-io.mjs',
          targetId: 'windows-x64',
          reason: 'no qualification run record for target windows-x64',
        },
      ]);
      expect(result.calibrationOnly).toEqual([]);
      const unknownHost = compareCollection({
        plan,
        collected,
        requireComplete: true,
        hostPlatform: 'win32',
        hostTarget: null,
      });
      expect(unknownHost.missingProducers.map((entry) => entry.reason)).toEqual(
        ['this host is not an acceptance target'],
      );
    });

    // A frozen windows-x64 set bound to the calibration PASS record cal-1.
    function freezeSet(store: EvidenceStore): void {
      record(store, {});
      store.freezeQualificationSet(setDraft(store));
    }

    function qualify(store: EvidenceStore, overrides: Json = {}): void {
      store.writeRunRecord(
        qualificationRecord(store, overrides) as unknown as RunRecord,
      );
    }

    it('keeps a script case missing when its record failed', () => {
      const { store, root } = makeStore();
      freezeSet(store);
      qualify(store, { result: 'FAIL', digests: [] });
      const result = complete(root);
      expect(result.ok).toBe(false);
      expect(result.scriptEvidence).toEqual([]);
      expect(result.missingProducers.map((entry) => entry.reason)).toEqual([
        'latest qualification run record qual-1 is FAIL (applicable)',
      ]);
    });

    it('never counts a calibration PASS, only a qualification PASS', () => {
      const { store, root } = makeStore();
      record(store, {});
      const calibrated = complete(root);
      expect(calibrated.ok).toBe(false);
      expect(calibrated.scriptEvidence).toEqual([]);
      expect(calibrated.missingProducers.map((entry) => entry.reason)).toEqual([
        'no qualification run record for target windows-x64',
      ]);
      expect(calibrated.calibrationOnly).toEqual([
        {
          caseId: 'PERF-09.1',
          targetId: 'windows-x64',
          runRecordIds: ['cal-1'],
        },
      ]);

      store.freezeQualificationSet(setDraft(store));
      qualify(store);
      const qualified = complete(root);
      expect(qualified.missingProducers).toEqual([]);
      expect(qualified.calibrationOnly).toEqual([]);
      expect(qualified.scriptEvidence).toEqual([
        {
          caseId: 'PERF-09.1',
          targetId: 'windows-x64',
          runRecordIds: ['qual-1'],
        },
      ]);
      expect(qualified.ok).toBe(true);
    });

    it('counts a script case implemented from a valid PASS record for this target', () => {
      const { store, root } = makeStore();
      freezeSet(store);
      qualify(store);
      const result = complete(root);
      expect(result.missingProducers).toEqual([]);
      expect(result.invalidRecords).toEqual([]);
      expect(result.scriptEvidence).toEqual([
        {
          caseId: 'PERF-09.1',
          targetId: 'windows-x64',
          runRecordIds: ['qual-1'],
        },
      ]);
      expect(result.ok).toBe(true);

      qualify(store, {
        runRecordId: 'qual-2',
        attempt: 2,
        result: 'FAIL',
        digests: [],
        startAndEndUtc: {
          start: '2026-11-14T00:00:00Z',
          end: '2026-11-14T00:01:00Z',
        },
      });
      const regressed = complete(root);
      expect(regressed.ok).toBe(false);
      expect(regressed.missingProducers.map((entry) => entry.reason)).toEqual([
        'latest qualification run record qual-2 is FAIL (applicable)',
      ]);
    });

    it('does not count a PASS record for another target', () => {
      const { store, root } = makeStore();
      record(store, { runRecordId: 'cal-linux', targetId: 'linux-glibc-x64' });
      store.freezeQualificationSet(
        setDraft(store, {
          calibrationRecordId: 'cal-linux',
          qualificationSetId: 'qs-linux',
          targetId: 'linux-glibc-x64',
          requiredSlots: [
            {
              requiredSlotId: 'slot-node-rep1',
              variantId: 'managed-node',
              criterionId: 'PERF-09',
              clauseId: 'PERF-09.1',
              targetId: 'linux-glibc-x64',
              cohort: 'physical',
              repetitionId: 'rep-1',
              workloadId: 'soak',
            },
          ],
        }),
      );
      qualify(store, {
        qualificationSetId: 'qs-linux',
        targetId: 'linux-glibc-x64',
      });
      const result = complete(root);
      expect(result.ok).toBe(false);
      expect(result.scriptEvidence).toEqual([]);
      expect(result.calibrationOnly).toEqual([]);
      expect(result.missingProducers.map((entry) => entry.caseId)).toEqual([
        'PERF-09.1',
      ]);
      expect(complete(root, 'linux-glibc-x64').scriptEvidence).toEqual([
        {
          caseId: 'PERF-09.1',
          targetId: 'linux-glibc-x64',
          runRecordIds: ['qual-1'],
        },
      ]);
      const otherHost = complete(root, 'macos-arm64');
      expect(otherHost.missingProducers).toEqual([]);
      expect(otherHost.notApplicable).toEqual([
        {
          caseId: 'PERF-09.1',
          command: 'node scripts/bench-io.mjs',
          targets: ['windows-x64', 'linux-glibc-x64'],
        },
      ]);
    });

    it('reports a malformed record and never counts it', () => {
      const { root } = makeStore();
      fs.mkdirSync(path.join(root, 'broken'));
      fs.writeFileSync(path.join(root, 'broken', 'run-record.json'), '{');
      fs.mkdirSync(path.join(root, 'no-digest'));
      fs.writeFileSync(
        path.join(root, 'no-digest', 'run-record.json'),
        JSON.stringify(runFixture({ runRecordId: 'no-digest', digests: [] })),
      );
      fs.mkdirSync(path.join(root, 'renamed'));
      fs.writeFileSync(
        path.join(root, 'renamed', 'run-record.json'),
        JSON.stringify(runFixture({ runRecordId: 'cal-1' })),
      );
      const result = complete(root);
      expect(result.ok).toBe(false);
      expect(result.scriptEvidence).toEqual([]);
      expect(result.missingProducers.map((entry) => entry.caseId)).toEqual([
        'PERF-09.1',
      ]);
      expect(result.invalidRecords.map((entry) => entry.path)).toEqual([
        'broken/run-record.json',
        'no-digest/run-record.json',
        'renamed/run-record.json',
      ]);
      expect(result.invalidRecords[2]?.errors).toEqual([
        'runRecordId "cal-1" does not match its directory renamed',
      ]);
      expect(() => readRunRecords({ root } as never)).toThrow(
        'needs a run-record validator',
      );
    });
  });

  it('requires a platform-scoped selector only on matching hosts', () => {
    const plan = {
      cases: [
        {
          caseId: 'AAA-01.1',
          criterionId: 'AAA-01',
          clauseId: 'AAA-01.1',
          clausePolicy: 'required-native',
          targets: ['windows-x64', 'linux-glibc-x64'],
          state: 'implemented',
          producer: {
            type: 'vitest',
            selectors: [
              { file: 'tests/io/evidence.test.ts', namePrefix: 'AAA-01.1' },
              {
                file: 'tests/io/native.win32.test.ts',
                namePrefix: 'AAA-01.1',
                platforms: ['win32'],
              },
            ],
          },
          evidence: ['run-record.json'],
        },
        {
          caseId: 'AAA-02.1',
          criterionId: 'AAA-02',
          clauseId: 'AAA-02.1',
          clausePolicy: 'required-native',
          targets: ['windows-x64', 'linux-glibc-x64'],
          state: 'implemented',
          producer: {
            type: 'vitest',
            selectors: [
              {
                file: 'tests/io/native.win32.test.ts',
                namePrefix: 'AAA-02.1',
                platforms: ['win32'],
              },
            ],
          },
          evidence: ['run-record.json'],
        },
      ],
    };
    const shared = { file: 'tests/io/evidence.test.ts', name: 'AAA-01.1 a' };
    const native1 = {
      file: 'tests/io/native.win32.test.ts',
      name: 'AAA-01.1 b',
    };
    const native2 = {
      file: 'tests/io/native.win32.test.ts',
      name: 'AAA-02.1 c',
    };

    const windows = compareCollection({
      plan,
      collected: [shared, native1, native2],
      requireComplete: true,
      hostPlatform: 'win32',
      hostTarget: 'windows-x64',
    });
    expect(windows.missing).toEqual([]);
    expect(windows.notApplicable).toEqual([]);

    const windowsWithout = compareCollection({
      plan,
      collected: [shared, native2],
      requireComplete: true,
      hostPlatform: 'win32',
      hostTarget: 'windows-x64',
    });
    expect(windowsWithout.ok).toBe(false);
    expect(windowsWithout.missing).toEqual([
      {
        caseId: 'AAA-01.1',
        file: 'tests/io/native.win32.test.ts',
        namePrefix: 'AAA-01.1',
        state: 'implemented',
      },
    ]);

    const linux = compareCollection({
      plan,
      collected: [shared],
      requireComplete: true,
      hostPlatform: 'linux',
      hostTarget: 'linux-glibc-x64',
    });
    expect(linux.ok).toBe(false);
    expect(linux.notApplicable.map((entry) => entry.caseId)).toEqual([
      'AAA-01.1',
      'AAA-02.1',
    ]);
    // AAA-01.1 is complete on Linux through its shared selector; AAA-02.1 has
    // no selector for Linux, so it cannot pass vacuously.
    expect(linux.missing).toEqual([
      {
        caseId: 'AAA-02.1',
        file: null,
        namePrefix: null,
        state: 'implemented',
        reason: 'no selector applies to platform linux',
      },
    ]);
    expect(linux.extra).toEqual([]);

    const windowsOnly = {
      cases: plan.cases.map((entry) => ({
        ...entry,
        targets: ['windows-x64'],
      })),
    };
    const linuxScoped = compareCollection({
      plan: windowsOnly,
      collected: [shared],
      requireComplete: true,
      hostPlatform: 'linux',
      hostTarget: 'linux-glibc-x64',
    });
    expect(linuxScoped.missing).toEqual([]);
    expect(linuxScoped.ok).toBe(true);

    const badScope = {
      cases: [
        {
          ...plan.cases[1],
          producer: {
            type: 'vitest',
            selectors: [
              {
                file: 'tests/io/native.win32.test.ts',
                namePrefix: 'AAA-02.1',
                platforms: [],
              },
            ],
          },
        },
      ],
    };
    expect(() =>
      compareCollection({ plan: badScope, collected: [native2] }),
    ).toThrow('declares invalid platforms');
  });

  it('reports package scripts and CI that do not invoke the io configs', () => {
    const unwired = auditWiring({
      packageJsonText: JSON.stringify({ scripts: { test: 'vitest run' } }),
      workflowTexts: ['on: push'],
    });
    expect(unwired.ok).toBe(false);
    expect(unwired.missing).toHaveLength(4);
    const wired = auditWiring({
      packageJsonText: JSON.stringify({
        scripts: {
          'test:io': 'vitest run --config vitest.io.config.ts',
          'typecheck:io': 'tsc --project tsconfig.io.json --noEmit',
        },
      }),
      workflowTexts: [
        'run: vitest run --config vitest.io.config.ts && tsc -p tsconfig.io.json --noEmit',
      ],
    });
    expect(wired).toEqual({ ok: true, missing: [] });
  });

  it('refuses a qualification trial that ran outside its frozen source, build or budget', () => {
    const { store } = makeStore();
    record(store, {});
    store.freezeQualificationSet(setDraft(store));
    expect(() =>
      store.writeRunRecord(
        qualificationRecord(store, {
          sourceCommit: 'fffffff',
          frozenBudgetHash: THIRD_HASH,
        }) as unknown as RunRecord,
      ),
    ).toThrow(/ran source fffffff/);
    expect(() =>
      store.writeRunRecord(
        qualificationRecord(store, {
          frozenBudgetHash: THIRD_HASH,
        }) as unknown as RunRecord,
      ),
    ).toThrow(/ran budget/);
    expect(() =>
      store.writeRunRecord(
        qualificationRecord(store, {
          variantBuildId: 'build-9',
        }) as unknown as RunRecord,
      ),
    ).toThrow(/ran build build-9/);
    const accepted = store.writeRunRecord(
      qualificationRecord(store, {}) as unknown as RunRecord,
    );
    const tampered = JSON.parse(fs.readFileSync(accepted.path, 'utf8')) as Json;
    tampered['sourceCommit'] = 'fffffff';
    fs.writeFileSync(accepted.path, `${JSON.stringify(tampered, null, 2)}\n`);
    const ledger = store.qualificationLedger('qs-1');
    expect(ledger.findings.join('\n')).toContain('ran source fffffff');
    expect(ledger.overall).not.toBe('PASS');
  });

  it('refuses an unchanged linked successor of a failed set', () => {
    const { store } = makeStore();
    record(store, {});
    store.freezeQualificationSet(setDraft(store));
    store.writeRunRecord(
      qualificationRecord(store, {
        runRecordId: 'qual-fail',
        result: 'FAIL',
        digests: [],
      }) as unknown as RunRecord,
    );
    const renamed = setDraft(store);
    renamed.qualificationSetId = 'qs-renamed';
    renamed.supersedesQualificationSetId = 'qs-1';
    expect(() => store.freezeQualificationSet(renamed)).toThrow(
      /repeats the frozen bindings/,
    );
    const corrected = setDraft(store);
    corrected.qualificationSetId = 'qs-corrected';
    corrected.supersedesQualificationSetId = 'qs-1';
    corrected.variants = [
      {
        variantId: 'managed-node',
        role: 'qualification',
        sourceCommit: 'abcdef2',
        buildId: 'build-2',
        artifactDigest: OTHER_HASH,
      },
    ];
    expect(store.freezeQualificationSet(corrected).qualificationSetId).toBe(
      'qs-corrected',
    );
  });

  it('keeps an unchanged successor from outliving a later predecessor failure', () => {
    const { store } = makeStore();
    record(store, {});
    store.freezeQualificationSet(setDraft(store));
    const legacySuccessor = setDraft(store);
    legacySuccessor.qualificationSetId = 'qs-legacy';
    legacySuccessor.supersedesQualificationSetId = 'qs-1';
    store.freezeQualificationSet(legacySuccessor);
    store.writeRunRecord(
      qualificationRecord(store, {
        runRecordId: 'qual-fail',
        qualificationSetId: 'qs-1',
        result: 'FAIL',
        digests: [],
      }) as unknown as RunRecord,
    );
    store.writeRunRecord(
      qualificationRecord(store, {
        runRecordId: 'legacy-pass',
        qualificationSetId: 'qs-legacy',
      }) as unknown as RunRecord,
    );
    const ledger = store.qualificationLedger('qs-legacy');
    expect(ledger.findings.join('\n')).toContain(
      'unchanged from qs-1, which records a valid failure',
    );
    expect(ledger.overall).toBe('BLOCKED');
  });

  it('requires a separate observation artifact bound to the rule and the trial', () => {
    const { store } = makeStore();
    record(store, {});
    store.freezeQualificationSet(setDraft(store));
    const failed = store.writeRunRecord(
      qualificationRecord(store, {
        runRecordId: 'qual-fail',
        result: 'FAIL',
        digests: [],
      }) as unknown as RunRecord,
    );
    store.writeRunRecord(
      qualificationRecord(store, {
        runRecordId: 'qual-replacement',
        attempt: 2,
      }) as unknown as RunRecord,
    );
    const ownDigest = sha256Digest(fs.readFileSync(failed.path));
    expect(() =>
      store.writeDisposition(
        dispositionRecord(store, {
          evidenceDigests: [ownDigest],
        }) as unknown as DispositionRecord,
      ),
    ).toThrow(/cites no environmental observation/);
    const base = dispositionRecord(store, {
      dispositionRecordId: 'disp-base',
    });
    const wrongRule = writeObservation(store, base, {
      observationRecordId: 'obs-wrong-rule',
      ruleId: 'clock-jump',
    });
    expect(() =>
      store.writeDisposition(
        dispositionRecord(store, {
          evidenceDigests: [wrongRule],
        }) as unknown as DispositionRecord,
      ),
    ).toThrow(/records rule clock-jump/);
    const accepted = dispositionRecord(store, {
      dispositionRecordId: 'disp-accept',
    });
    store.writeDisposition(accepted as unknown as DispositionRecord);
    const ledger = store.qualificationLedger('qs-1');
    expect(ledger.overall).toBe('PASS');
    expect(ledger.counts.excluded).toBe(1);
    expect(ledger.counts.attempts).toBe(2);
    expect(store.readRunRecord('qual-fail').result).toBe('FAIL');
  });

  it('restores a failure when its observation is no longer bound', () => {
    const { store } = makeStore();
    record(store, {});
    store.freezeQualificationSet(setDraft(store));
    store.writeRunRecord(
      qualificationRecord(store, {
        runRecordId: 'qual-fail',
        result: 'FAIL',
        digests: [],
      }) as unknown as RunRecord,
    );
    store.writeRunRecord(
      qualificationRecord(store, {
        runRecordId: 'qual-replacement',
        attempt: 2,
      }) as unknown as RunRecord,
    );
    store.writeDisposition(
      dispositionRecord(store) as unknown as DispositionRecord,
    );
    expect(store.qualificationLedger('qs-1').overall).toBe('PASS');
    const observationFile = path.join(
      store.observationsDirectory,
      'obs-disp-1.json',
    );
    fs.rmSync(observationFile, { force: true });
    const ledger = store.qualificationLedger('qs-1');
    expect(ledger.findings.join('\n')).toContain(
      'cites no bound environmental observation',
    );
    expect(ledger.overall).toBe('FAIL');
  });

  it('restores a lost observation as a blocking failure for linked successors', () => {
    const { store } = makeStore();
    record(store, {});
    store.freezeQualificationSet(setDraft(store));
    const legacySuccessor = setDraft(store);
    legacySuccessor.qualificationSetId = 'qs-successor';
    legacySuccessor.supersedesQualificationSetId = 'qs-1';
    store.freezeQualificationSet(legacySuccessor);
    store.writeRunRecord(
      qualificationRecord(store, {
        runRecordId: 'qual-fail',
        result: 'FAIL',
        digests: [],
      }) as unknown as RunRecord,
    );
    store.writeRunRecord(
      qualificationRecord(store, {
        runRecordId: 'qual-replacement',
        attempt: 2,
      }) as unknown as RunRecord,
    );
    store.writeDisposition(
      dispositionRecord(store) as unknown as DispositionRecord,
    );
    expect(store.qualificationLedger('qs-successor').overall).toBe('BLOCKED');
    fs.rmSync(path.join(store.observationsDirectory, 'obs-disp-1.json'), {
      force: true,
    });
    const renamed = setDraft(store);
    renamed.qualificationSetId = 'qs-after-loss';
    renamed.supersedesQualificationSetId = 'qs-1';
    expect(() => store.freezeQualificationSet(renamed)).toThrow(
      /repeats the frozen bindings/,
    );
    expect(store.qualificationLedger('qs-successor').overall).toBe('BLOCKED');
  });
});
