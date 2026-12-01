/**
 * @license
 * Copyright 2025 Qwen
 * SPDX-License-Identifier: Apache-2.0
 */

import { createHash, randomUUID } from 'node:crypto';
import fs from 'node:fs';
import path from 'node:path';
import { fileURLToPath } from 'node:url';

/**
 * Immutable acceptance evidence store.
 *
 * Three artifacts stay separate, as the acceptance criteria require: an
 * immutable run record per attempted trial, an append-only disposition record
 * that can exclude one trial from scoring for a predefined environmental
 * reason, and a frozen qualification-set definition. Nothing here rewrites an
 * existing file: creation is exclusive (`wx`) and a collision is an error.
 *
 * The aggregate manifest is a derived index, not the ledger itself. Two
 * processes appending at the same instant can lose one index entry; the record
 * stays intact, manifestGaps() reports the omission and rebuildManifest()
 * restores it, and scoring refuses a set whose ledger has gaps.
 */

export type Cohort = 'physical' | 'vm-native' | 'container-native';
export type Role = 'calibration' | 'qualification';
export type ClausePolicy =
  | 'required-native'
  | 'optional-with-fallback'
  | 'intentionally-unsupported';
export type ClauseDisposition =
  | 'applicable'
  | 'not-applicable'
  | 'unsupported-asserted'
  | 'fallback-passed';
export type RunResult = 'PASS' | 'FAIL' | 'UNQUALIFIED' | 'BLOCKED';
export type TargetId =
  | 'windows-x64'
  | 'windows-arm64'
  | 'macos-x64'
  | 'macos-arm64'
  | 'linux-glibc-x64'
  | 'linux-glibc-arm64';

export const TARGET_IDS: readonly TargetId[] = [
  'windows-x64',
  'windows-arm64',
  'macos-x64',
  'macos-arm64',
  'linux-glibc-x64',
  'linux-glibc-arm64',
];

export const COHORTS: readonly Cohort[] = [
  'physical',
  'vm-native',
  'container-native',
];

export const ROLES: readonly Role[] = ['calibration', 'qualification'];

export const CLAUSE_POLICIES: readonly ClausePolicy[] = [
  'required-native',
  'optional-with-fallback',
  'intentionally-unsupported',
];

export const RUN_RESULTS: readonly RunResult[] = [
  'PASS',
  'FAIL',
  'UNQUALIFIED',
  'BLOCKED',
];

export interface RunRecord {
  recordType: 'run';
  runRecordId: string;
  runId: string;
  attempt: number;
  variantId: string;
  criterionId: string;
  clauseId: string;
  clausePolicy: ClausePolicy;
  clauseDisposition: ClauseDisposition;
  targetId: TargetId;
  cohort: Cohort;
  repetitionId: string;
  role: Role;
  qualificationSetId: string | null;
  qualificationSetDefinitionHash?: string;
  variantBuildId?: string;
  variantArtifactDigest?: string;
  workloadId: string;
  counterScope: string;
  osBuild: string;
  architecture: string;
  cpuClass: string;
  storageClass: string;
  libcOrAbi: string;
  nodeVersion: string;
  rustAndCargoVersion: string;
  shellVersions: string;
  nativeAdapterVersion: string;
  workerProtocolVersion: string;
  sourceCommit: string;
  startAndEndUtc: { start: string; end: string };
  command: string;
  fixture: string;
  seed: number | string | null;
  expectedResult: string | Record<string, unknown>;
  observedResult: string | Record<string, unknown>;
  byteCounts: Record<string, number>;
  digests: string[];
  counterValues: Record<string, number | string | null>;
  memorySamples: unknown[];
  nativeHardwareFlag: boolean;
  rawSampleFilenames: string[];
  excludedSampleFilenames: string[];
  logOrDigestFilenames: string[];
  result: RunResult;
  hypervisor?: string;
  guestBuild?: string;
  legacyVariant?: string;
  candidateVariant?: string;
  frozenBudgetHash?: string;
  frozenAt?: string;
  [extra: string]: unknown;
}

export interface DispositionRecord {
  recordType: 'disposition';
  dispositionRecordId: string;
  runRecordId: string;
  criterionId: string;
  clauseId: string;
  targetId: TargetId;
  cohort: Cohort;
  role: Role;
  variantId: string;
  repetitionId: string;
  qualificationSetId: string;
  requiredSlotId: string;
  disposition: 'invalid-environmental';
  ruleId: string;
  reason: string;
  evidenceDigests: string[];
  replacementRunRecordId: string;
  recordedAt: string;
}

export interface EnvironmentalObservation {
  recordType: 'environmental-observation';
  observationRecordId: string;
  ruleId: string;
  qualificationSetId: string;
  runRecordId: string;
  criterionId: string;
  clauseId: string;
  targetId: TargetId;
  cohort: Cohort;
  role: Role;
  variantId: string;
  repetitionId: string;
  attempt: number;
  observedAt: string;
  observer: string;
  detail: string;
}

export interface QualificationVariant {
  variantId: string;
  role: Role;
  sourceCommit: string;
  buildId: string;
  artifactDigest: string;
}

export interface RequiredSlot {
  requiredSlotId: string;
  variantId: string;
  criterionId: string;
  clauseId: string;
  targetId: TargetId;
  cohort: Cohort;
  repetitionId: string;
  workloadId: string;
}

export interface EnvironmentalInvalidationRule {
  ruleId: string;
  description: string;
}

export interface QualificationSet {
  recordType: 'qualification-set';
  qualificationSetId: string;
  definitionHash: string;
  frozenAt: string;
  appendOnly: true;
  targetId: TargetId;
  cohort: Cohort;
  criterionIds: string[];
  supersedesQualificationSetId?: string | null;
  workloadManifestHash: string;
  budgetManifestHash: string;
  variants: QualificationVariant[];
  requiredSlots: RequiredSlot[];
  calibrationRecords: Array<{ runRecordId: string; digest: string }>;
  environmentalInvalidationRules: EnvironmentalInvalidationRule[];
}

export interface ManifestEntry {
  criterionId: string;
  clauseId: string;
  targetId: string;
  cohort: string;
  role: string;
  variantId: string;
  repetitionId: string;
  qualificationSetId: string | null;
  runId: string;
  attempt: number;
}

export interface AggregateManifest {
  schemaVersion: 1;
  key: 'runRecordId';
  entries: Record<string, ManifestEntry>;
}

export type EvidenceErrorCode =
  | 'EVIDENCE_COLLISION'
  | 'EVIDENCE_INVALID'
  | 'EVIDENCE_REFERENCE'
  | 'EVIDENCE_UNSAFE_ID'
  | 'EVIDENCE_SCHEMA';

export class EvidenceError extends Error {
  readonly code: EvidenceErrorCode;

  constructor(code: EvidenceErrorCode, message: string) {
    super(message);
    this.name = 'EvidenceError';
    this.code = code;
  }
}

const RESERVED_RECORD_IDS = new Set([
  'manifest',
  'manifest.json',
  'dispositions',
  'qualification-sets',
  'observations',
]);

const SAFE_ID = /^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$/;

export function assertSafeId(id: string, label: string): void {
  if (!SAFE_ID.test(id) || id === '.' || id === '..') {
    throw new EvidenceError(
      'EVIDENCE_UNSAFE_ID',
      `${label} must be a flat identifier matching ${SAFE_ID.source}; got ${JSON.stringify(id)}`,
    );
  }
  if (RESERVED_RECORD_IDS.has(id)) {
    throw new EvidenceError(
      'EVIDENCE_UNSAFE_ID',
      `${label} must not reuse the reserved evidence directory name ${JSON.stringify(id)}`,
    );
  }
}

export function canonicalJson(value: unknown): string {
  return JSON.stringify(sortValue(value));
}

function sortValue(value: unknown): unknown {
  if (Array.isArray(value)) {
    return value.map(sortValue);
  }
  if (value !== null && typeof value === 'object') {
    const source = value as Record<string, unknown>;
    const out: Record<string, unknown> = {};
    for (const key of Object.keys(source).sort()) {
      out[key] = sortValue(source[key]);
    }
    return out;
  }
  return value;
}

export function sha256Digest(value: string | Buffer): string {
  return `sha256:${createHash('sha256').update(value).digest('hex')}`;
}

/* -------------------------------------------------------------------------- */
/* JSON Schema subset validator                                               */
/* -------------------------------------------------------------------------- */

type SchemaNode = Record<string, unknown>;

const SUPPORTED_KEYWORDS = new Set([
  '$schema',
  '$id',
  '$defs',
  '$ref',
  'title',
  'description',
  'type',
  'required',
  'properties',
  'additionalProperties',
  'enum',
  'const',
  'pattern',
  'minLength',
  'maxLength',
  'minimum',
  'maximum',
  'minItems',
  'uniqueItems',
  'items',
  'allOf',
  'anyOf',
  'oneOf',
  'not',
  'if',
  'then',
  'else',
]);

/**
 * Reject any keyword this validator does not implement. A schema that silently
 * grows an unsupported construct would otherwise validate nothing.
 */
export function assertSchemaSupported(schema: unknown, at = '#'): void {
  if (schema === null || typeof schema !== 'object' || Array.isArray(schema)) {
    throw new EvidenceError(
      'EVIDENCE_SCHEMA',
      `schema node at ${at} must be an object`,
    );
  }
  const node = schema as SchemaNode;
  for (const key of Object.keys(node)) {
    if (!SUPPORTED_KEYWORDS.has(key)) {
      throw new EvidenceError(
        'EVIDENCE_SCHEMA',
        `unsupported JSON Schema keyword ${JSON.stringify(key)} at ${at}`,
      );
    }
  }
  const numericKeywords = [
    'minLength',
    'maxLength',
    'minimum',
    'maximum',
    'minItems',
  ];
  for (const key of numericKeywords) {
    const value = node[key];
    if (value !== undefined && typeof value !== 'number') {
      throw new EvidenceError(
        'EVIDENCE_SCHEMA',
        `${key} at ${at} must be a number`,
      );
    }
  }
  if (
    node['uniqueItems'] !== undefined &&
    typeof node['uniqueItems'] !== 'boolean'
  ) {
    throw new EvidenceError(
      'EVIDENCE_SCHEMA',
      `uniqueItems at ${at} must be a boolean`,
    );
  }
  for (const key of [
    'pattern',
    '$ref',
    '$schema',
    '$id',
    'title',
    'description',
  ]) {
    const value = node[key];
    if (value !== undefined && typeof value !== 'string') {
      throw new EvidenceError(
        'EVIDENCE_SCHEMA',
        `${key} at ${at} must be a string`,
      );
    }
  }
  const enumeration = node['enum'];
  if (
    enumeration !== undefined &&
    (!Array.isArray(enumeration) || enumeration.length === 0)
  ) {
    throw new EvidenceError(
      'EVIDENCE_SCHEMA',
      `enum at ${at} must be a non-empty array`,
    );
  }
  const requiredNames = node['required'];
  if (
    requiredNames !== undefined &&
    (!Array.isArray(requiredNames) ||
      requiredNames.some((name) => typeof name !== 'string'))
  ) {
    throw new EvidenceError(
      'EVIDENCE_SCHEMA',
      `required at ${at} must be an array of strings`,
    );
  }
  const declaredTypes = node['type'];
  if (declaredTypes !== undefined) {
    const list = Array.isArray(declaredTypes) ? declaredTypes : [declaredTypes];
    const known = [
      'array',
      'boolean',
      'integer',
      'null',
      'number',
      'object',
      'string',
    ];
    if (
      list.length === 0 ||
      list.some((name) => typeof name !== 'string' || !known.includes(name))
    ) {
      throw new EvidenceError(
        'EVIDENCE_SCHEMA',
        `type at ${at} must name JSON types`,
      );
    }
  }

  for (const key of ['allOf', 'anyOf', 'oneOf']) {
    const branches = node[key];
    if (branches === undefined) {
      continue;
    }
    if (!Array.isArray(branches)) {
      throw new EvidenceError(
        'EVIDENCE_SCHEMA',
        `${key} at ${at} must be an array`,
      );
    }
    branches.forEach((branch, index) =>
      assertSchemaSupported(branch, `${at}/${key}/${index}`),
    );
  }
  if (node['not'] !== undefined) {
    assertSchemaSupported(node['not'], `${at}/not`);
  }
  for (const key of ['if', 'then', 'else', 'items']) {
    const nested = node[key];
    if (nested !== undefined) {
      assertSchemaSupported(nested, `${at}/${key}`);
    }
  }
  const additional = node['additionalProperties'];
  if (additional !== undefined && typeof additional !== 'boolean') {
    assertSchemaSupported(additional, `${at}/additionalProperties`);
  }
  const properties = node['properties'];
  if (properties !== undefined) {
    if (properties === null || typeof properties !== 'object') {
      throw new EvidenceError(
        'EVIDENCE_SCHEMA',
        `properties at ${at} must be an object`,
      );
    }
    for (const [name, sub] of Object.entries(properties as SchemaNode)) {
      assertSchemaSupported(sub, `${at}/properties/${name}`);
    }
  }
  const defs = node['$defs'];
  if (defs !== undefined) {
    if (defs === null || typeof defs !== 'object') {
      throw new EvidenceError(
        'EVIDENCE_SCHEMA',
        `$defs at ${at} must be an object`,
      );
    }
    for (const [name, sub] of Object.entries(defs as SchemaNode)) {
      assertSchemaSupported(sub, `${at}/$defs/${name}`);
    }
  }
}

function check(
  value: unknown,
  schema: SchemaNode,
  root: SchemaRoot,
  at: string,
): string[] {
  const errors: string[] = [];
  collectErrors(value, schema, root, at, errors);
  return errors;
}

function jsonTypeOf(value: unknown): string {
  if (value === null) {
    return 'null';
  }
  if (Array.isArray(value)) {
    return 'array';
  }
  if (typeof value === 'number') {
    return Number.isInteger(value) ? 'integer' : 'number';
  }
  return typeof value;
}

function matchesType(value: unknown, expected: string): boolean {
  const actual = jsonTypeOf(value);
  if (expected === 'number') {
    return actual === 'number' || actual === 'integer';
  }
  return actual === expected;
}

function deepEqual(a: unknown, b: unknown): boolean {
  return canonicalJson(a) === canonicalJson(b);
}

interface SchemaRoot {
  $defs?: Record<string, SchemaNode>;
}

function resolveRef(root: SchemaRoot, ref: string): SchemaNode {
  const match = /^#\/\$defs\/([A-Za-z0-9_-]+)$/.exec(ref);
  const defs = root.$defs;
  if (!match || defs === undefined) {
    throw new EvidenceError(
      'EVIDENCE_SCHEMA',
      `only local #/$defs/<name> references are supported; got ${ref}`,
    );
  }
  const name = match[1] as string;
  const target = defs[name];
  if (target === undefined) {
    throw new EvidenceError('EVIDENCE_SCHEMA', `unresolved $ref ${ref}`);
  }
  return target;
}

function collectErrors(
  value: unknown,
  schema: SchemaNode,
  root: SchemaRoot,
  at: string,
  errors: string[],
): void {
  if (typeof schema['$ref'] === 'string') {
    collectErrors(value, resolveRef(root, schema['$ref']), root, at, errors);
  }

  if (schema['const'] !== undefined && !deepEqual(value, schema['const'])) {
    errors.push(`${at}: expected constant ${canonicalJson(schema['const'])}`);
  }

  const enumValues = schema['enum'];
  if (Array.isArray(enumValues)) {
    if (!enumValues.some((candidate) => deepEqual(value, candidate))) {
      errors.push(
        `${at}: ${canonicalJson(value)} is not one of ${canonicalJson(enumValues)}`,
      );
    }
  }

  const declared = schema['type'];
  if (declared !== undefined) {
    const allowed = Array.isArray(declared) ? declared : [declared];
    if (!allowed.some((entry) => matchesType(value, String(entry)))) {
      errors.push(
        `${at}: expected type ${allowed.join(' or ')}, got ${jsonTypeOf(value)}`,
      );
    }
  }

  if (typeof value === 'string') {
    if (
      typeof schema['minLength'] === 'number' &&
      value.length < schema['minLength']
    ) {
      errors.push(`${at}: shorter than minLength ${schema['minLength']}`);
    }
    if (
      typeof schema['maxLength'] === 'number' &&
      value.length > schema['maxLength']
    ) {
      errors.push(`${at}: longer than maxLength ${schema['maxLength']}`);
    }
    if (typeof schema['pattern'] === 'string') {
      if (!new RegExp(schema['pattern']).test(value)) {
        errors.push(`${at}: does not match ${schema['pattern']}`);
      }
    }
  }

  if (typeof value === 'number') {
    if (typeof schema['minimum'] === 'number' && value < schema['minimum']) {
      errors.push(`${at}: below minimum ${schema['minimum']}`);
    }
    if (typeof schema['maximum'] === 'number' && value > schema['maximum']) {
      errors.push(`${at}: above maximum ${schema['maximum']}`);
    }
  }

  if (Array.isArray(value)) {
    if (
      typeof schema['minItems'] === 'number' &&
      value.length < schema['minItems']
    ) {
      errors.push(`${at}: fewer than minItems ${schema['minItems']}`);
    }
    if (schema['uniqueItems'] === true) {
      const seen = new Set<string>();
      for (const item of value) {
        const key = canonicalJson(item);
        if (seen.has(key)) {
          errors.push(`${at}: duplicate item ${key}`);
        }
        seen.add(key);
      }
    }
    const items = schema['items'];
    if (items !== undefined) {
      value.forEach((item, index) =>
        collectErrors(
          item,
          items as SchemaNode,
          root,
          `${at}[${index}]`,
          errors,
        ),
      );
    }
  }

  if (value !== null && typeof value === 'object' && !Array.isArray(value)) {
    const record = value as Record<string, unknown>;
    const required = schema['required'];
    if (Array.isArray(required)) {
      for (const name of required) {
        if (!Object.prototype.hasOwnProperty.call(record, String(name))) {
          errors.push(`${at}: missing required field ${String(name)}`);
        }
      }
    }
    const properties = (schema['properties'] ?? {}) as Record<
      string,
      SchemaNode
    >;
    for (const [name, sub] of Object.entries(properties)) {
      if (Object.prototype.hasOwnProperty.call(record, name)) {
        collectErrors(record[name], sub, root, `${at}.${name}`, errors);
      }
    }
    const additional = schema['additionalProperties'];
    if (additional === false) {
      for (const name of Object.keys(record)) {
        if (!Object.prototype.hasOwnProperty.call(properties, name)) {
          errors.push(`${at}: unexpected field ${name}`);
        }
      }
    } else if (additional !== undefined && additional !== true) {
      for (const name of Object.keys(record)) {
        if (!Object.prototype.hasOwnProperty.call(properties, name)) {
          collectErrors(
            record[name],
            additional as SchemaNode,
            root,
            `${at}.${name}`,
            errors,
          );
        }
      }
    }
  }

  for (const branch of (schema['allOf'] as SchemaNode[] | undefined) ?? []) {
    collectErrors(value, branch, root, at, errors);
  }
  const anyOf = schema['anyOf'] as SchemaNode[] | undefined;
  if (anyOf !== undefined) {
    const matched = anyOf.some(
      (branch) => check(value, branch, root, at).length === 0,
    );
    if (!matched) {
      errors.push(`${at}: matched no anyOf branch`);
    }
  }
  const oneOf = schema['oneOf'] as SchemaNode[] | undefined;
  if (oneOf !== undefined) {
    const matches = oneOf.filter(
      (branch) => check(value, branch, root, at).length === 0,
    ).length;
    if (matches !== 1) {
      errors.push(`${at}: matched ${matches} oneOf branches, expected 1`);
    }
  }
  if (schema['not'] !== undefined) {
    if (check(value, schema['not'] as SchemaNode, root, at).length === 0) {
      errors.push(`${at}: matched a forbidden schema`);
    }
  }
  const condition = schema['if'] as SchemaNode | undefined;
  if (condition !== undefined) {
    const holds = check(value, condition, root, at).length === 0;
    const branch = holds ? schema['then'] : schema['else'];
    if (branch !== undefined) {
      collectErrors(value, branch as SchemaNode, root, at, errors);
    }
  }
}

export type DocumentKind =
  | 'run'
  | 'disposition'
  | 'qualification-set'
  | 'environmental-observation';

const KIND_DEF: Record<DocumentKind, string> = {
  run: '#/$defs/runRecord',
  disposition: '#/$defs/dispositionRecord',
  'qualification-set': '#/$defs/qualificationSet',
  'environmental-observation': '#/$defs/environmentalObservation',
};

const schemaPath = fileURLToPath(
  new URL('../run-record.schema.json', import.meta.url),
);

let cachedSchema: SchemaNode | undefined;

export function loadEvidenceSchema(): SchemaNode {
  if (cachedSchema === undefined) {
    const parsed: unknown = JSON.parse(fs.readFileSync(schemaPath, 'utf8'));
    assertSchemaSupported(parsed);
    cachedSchema = parsed as SchemaNode;
  }
  return cachedSchema;
}

export function validateEvidenceDocument(
  document: unknown,
  kind?: DocumentKind,
): string[] {
  const schema = loadEvidenceSchema();
  const errors: string[] = [];
  if (kind === undefined) {
    collectErrors(document, schema, schema, '$', errors);
    return errors;
  }
  const target = resolveRef(schema, KIND_DEF[kind]);
  collectErrors(document, target, schema, '$', errors);
  // The kind is explicit, but the discriminator must agree with it.
  const recordType = (document as { recordType?: unknown } | undefined)
    ?.recordType;
  const expected =
    kind === 'run'
      ? 'run'
      : kind === 'disposition'
        ? 'disposition'
        : kind === 'qualification-set'
          ? 'qualification-set'
          : 'environmental-observation';
  if (recordType !== expected) {
    errors.push(
      `$.recordType: expected ${JSON.stringify(expected)} for a ${kind} document`,
    );
  }
  return errors;
}

export function assertValidEvidenceDocument(
  document: unknown,
  kind: DocumentKind,
): void {
  const errors = validateEvidenceDocument(document, kind);
  if (errors.length > 0) {
    throw new EvidenceError(
      'EVIDENCE_INVALID',
      `invalid ${kind} document:\n  ${errors.join('\n  ')}`,
    );
  }
}

/* -------------------------------------------------------------------------- */
/* Filesystem helpers                                                         */
/* -------------------------------------------------------------------------- */

export function resolveRepoRoot(
  startDir = path.dirname(fileURLToPath(import.meta.url)),
): string {
  let current = path.resolve(startDir);
  for (;;) {
    if (fs.existsSync(path.join(current, 'pnpm-workspace.yaml'))) {
      return current;
    }
    const parent = path.dirname(current);
    if (parent === current) {
      throw new EvidenceError(
        'EVIDENCE_REFERENCE',
        `could not locate the repository root above ${startDir}`,
      );
    }
    current = parent;
  }
}

export function defaultEvidenceRoot(): string {
  return path.join(
    resolveRepoRoot(),
    'docs',
    'node-repl-io',
    'evidence',
    'runs',
  );
}

function writeExclusive(file: string, contents: string): void {
  fs.mkdirSync(path.dirname(file), { recursive: true });
  try {
    fs.writeFileSync(file, contents, { encoding: 'utf8', flag: 'wx' });
  } catch (error) {
    if ((error as NodeJS.ErrnoException).code === 'EEXIST') {
      throw new EvidenceError(
        'EVIDENCE_COLLISION',
        `refusing to overwrite existing evidence file ${file}`,
      );
    }
    throw error;
  }
}

function writeJsonAtomic(file: string, value: unknown): void {
  fs.mkdirSync(path.dirname(file), { recursive: true });
  const temporary = `${file}.${process.pid}.${randomUUID()}.tmp`;
  fs.writeFileSync(temporary, `${JSON.stringify(value, null, 2)}\n`, {
    encoding: 'utf8',
    flag: 'wx',
  });
  try {
    fs.renameSync(temporary, file);
  } catch (error) {
    fs.rmSync(temporary, { force: true });
    throw error;
  }
}

function readJson(file: string): unknown {
  return JSON.parse(fs.readFileSync(file, 'utf8'));
}

export interface SlotKey {
  criterionId: string;
  clauseId: string;
  targetId: string;
  cohort: string;
  role: string;
  variantId: string;
  repetitionId: string;
  qualificationSetId: string | null;
}

function slotOf(value: SlotKey): string {
  return [
    value.criterionId,
    value.clauseId,
    value.targetId,
    value.cohort,
    value.role,
    value.variantId,
    value.repetitionId,
    value.qualificationSetId === null ? '\u0000none' : value.qualificationSetId,
  ].join('|');
}

export interface SlotAttempt {
  runRecordId: string;
  attempt: number;
  result: RunResult;
  excluded: boolean;
  dispositionRecordId: string | null;
  ruleId: string | null;
}

export interface SlotOutcome {
  requiredSlotId: string;
  variantId: string;
  criterionId: string;
  clauseId: string;
  targetId: string;
  cohort: string;
  repetitionId: string;
  status: RunResult | 'MISSING';
  attempts: SlotAttempt[];
}

export interface QualificationLedger {
  qualificationSetId: string;
  definitionHash: string;
  overall: RunResult;
  slots: SlotOutcome[];
  counts: {
    slots: number;
    attempts: number;
    excluded: number;
    failed: number;
    missing: number;
  };
  findings: string[];
}

export interface QualificationSetDraft
  extends Omit<QualificationSet, 'definitionHash'> {
  definitionHash?: string;
}

/**
 * A frozen definition is hashed over everything except its own hash, so the
 * identifier a run record carries can be recomputed from the file.
 */
export function qualificationDefinitionHash(
  definition: QualificationSetDraft,
): string {
  const rest: Record<string, unknown> = { ...definition };
  delete rest['definitionHash'];
  return sha256Digest(canonicalJson(rest));
}

/**
 * Execution-relevant frozen bindings, with identifiers and timestamps left out.
 * Two sets with equal signatures describe the same builds, workloads, budgets
 * and slots, so the newer one cannot claim fresh evidence merely by being named
 * differently.
 */
function executionBindingSignature(record: QualificationSet): string {
  return canonicalJson({
    targetId: record.targetId,
    cohort: record.cohort,
    criterionIds: [...record.criterionIds].sort(),
    workloadManifestHash: record.workloadManifestHash,
    budgetManifestHash: record.budgetManifestHash,
    variants: record.variants
      .map((variant) => [
        variant.variantId,
        variant.role,
        variant.sourceCommit,
        variant.buildId,
        variant.artifactDigest,
      ])
      .sort(),
    requiredSlots: record.requiredSlots
      .map((slot) => [
        slot.variantId,
        slot.criterionId,
        slot.clauseId,
        slot.targetId,
        slot.cohort,
        slot.repetitionId,
        slot.workloadId,
      ])
      .sort(),
  });
}

export class EvidenceStore {
  readonly root: string;

  constructor(root: string = defaultEvidenceRoot()) {
    this.root = path.resolve(root);
  }

  get manifestPath(): string {
    return path.join(this.root, 'manifest.json');
  }

  get dispositionsDirectory(): string {
    return path.join(this.root, 'dispositions');
  }

  get qualificationSetsDirectory(): string {
    return path.join(this.root, 'qualification-sets');
  }

  get observationsDirectory(): string {
    return path.join(this.root, 'observations');
  }

  runRecordPath(runRecordId: string): string {
    assertSafeId(runRecordId, 'runRecordId');
    return path.join(this.root, runRecordId, 'run-record.json');
  }

  writeRunRecord(record: RunRecord): {
    path: string;
    digest: string;
    entry: ManifestEntry;
  } {
    this.validateRunRecord(record);
    const file = this.runRecordPath(record.runRecordId);
    if (this.readManifest().entries[record.runRecordId] !== undefined) {
      // Refuse before creating anything: a file written and then rejected would
      // be an attempt the ledger cannot attribute.
      throw new EvidenceError(
        'EVIDENCE_COLLISION',
        `aggregate manifest already maps ${record.runRecordId}`,
      );
    }
    const contents = `${JSON.stringify(record, null, 2)}\n`;
    writeExclusive(file, contents);
    const digest = sha256Digest(fs.readFileSync(file));
    if (digest !== sha256Digest(contents)) {
      throw new EvidenceError(
        'EVIDENCE_INVALID',
        `write verification failed for ${file}`,
      );
    }
    const entry = this.appendManifestEntry(record);
    return { path: file, digest, entry };
  }

  validateRunRecord(record: RunRecord): void {
    assertValidEvidenceDocument(record, 'run');
    assertSafeId(record.runRecordId, 'runRecordId');
    this.assertQualificationBinding(record);
  }

  readRunRecord(runRecordId: string): RunRecord {
    const file = this.runRecordPath(runRecordId);
    if (!fs.existsSync(file)) {
      throw new EvidenceError(
        'EVIDENCE_REFERENCE',
        `no run record ${runRecordId} at ${file}`,
      );
    }
    const record = readJson(file);
    // An immutable file can still be truncated or hand-edited on disk, so every
    // read re-establishes the schema contract before the value is scored.
    assertValidEvidenceDocument(record, 'run');
    return record as RunRecord;
  }

  listRunRecordIds(): string[] {
    if (!fs.existsSync(this.root)) {
      return [];
    }
    return fs
      .readdirSync(this.root, { withFileTypes: true })
      .filter(
        (entry) =>
          entry.isDirectory() &&
          fs.existsSync(path.join(this.root, entry.name, 'run-record.json')),
      )
      .map((entry) => entry.name)
      .sort();
  }

  readManifest(): AggregateManifest {
    if (!fs.existsSync(this.manifestPath)) {
      return { schemaVersion: 1, key: 'runRecordId', entries: {} };
    }
    const manifest = readJson(this.manifestPath) as AggregateManifest;
    if (
      manifest === null ||
      typeof manifest !== 'object' ||
      manifest.schemaVersion !== 1 ||
      manifest.key !== 'runRecordId' ||
      manifest.entries === null ||
      typeof manifest.entries !== 'object'
    ) {
      throw new EvidenceError(
        'EVIDENCE_INVALID',
        `aggregate manifest at ${this.manifestPath} is malformed; rebuild it from the run records`,
      );
    }
    return manifest;
  }

  private appendManifestEntry(record: RunRecord): ManifestEntry {
    const manifest = this.readManifest();
    if (manifest.entries[record.runRecordId] !== undefined) {
      throw new EvidenceError(
        'EVIDENCE_COLLISION',
        `aggregate manifest already maps ${record.runRecordId}`,
      );
    }
    const entry: ManifestEntry = {
      criterionId: record.criterionId,
      clauseId: record.clauseId,
      targetId: record.targetId,
      cohort: record.cohort,
      role: record.role,
      variantId: record.variantId,
      repetitionId: record.repetitionId,
      qualificationSetId: record.qualificationSetId,
      runId: record.runId,
      attempt: record.attempt,
    };
    manifest.entries[record.runRecordId] = entry;
    writeJsonAtomic(this.manifestPath, manifest);
    return entry;
  }

  /**
   * Rebuild the manifest from the immutable records on disk. Used to prove the
   * ledger never depends on a manifest that silently lost an attempt.
   */
  rebuildManifest(options: { dropMissing?: boolean } = {}): AggregateManifest {
    const missingRecords = this.manifestOrphans();
    if (missingRecords.length > 0 && options.dropMissing !== true) {
      throw new EvidenceError(
        'EVIDENCE_REFERENCE',
        `refusing to rebuild: the manifest lists records whose files are gone (${missingRecords.join(', ')}); pass dropMissing only after accepting that loss`,
      );
    }
    const entries: Record<string, ManifestEntry> = {};
    for (const id of this.listRunRecordIds()) {
      const record = this.readRunRecord(id);
      entries[id] = {
        criterionId: record.criterionId,
        clauseId: record.clauseId,
        targetId: record.targetId,
        cohort: record.cohort,
        role: record.role,
        variantId: record.variantId,
        repetitionId: record.repetitionId,
        qualificationSetId: record.qualificationSetId,
        runId: record.runId,
        attempt: record.attempt,
      };
    }
    const manifest: AggregateManifest = {
      schemaVersion: 1,
      key: 'runRecordId',
      entries,
    };
    writeJsonAtomic(this.manifestPath, manifest);
    return manifest;
  }

  /** Report manifest entries whose record file no longer exists. */
  manifestOrphans(): string[] {
    const manifest = this.readManifest();
    const present = new Set(this.listRunRecordIds());
    return Object.keys(manifest.entries)
      .filter((id) => !present.has(id))
      .sort();
  }

  /** Report records that exist on disk but are absent from the manifest. */
  manifestGaps(): string[] {
    const manifest = this.readManifest();
    return this.listRunRecordIds().filter(
      (id) => manifest.entries[id] === undefined,
    );
  }

  freezeQualificationSet(draft: QualificationSetDraft): QualificationSet {
    const expectedHash = qualificationDefinitionHash(draft);
    const record = {
      ...draft,
      definitionHash: draft.definitionHash ?? expectedHash,
    } as QualificationSet;
    assertValidEvidenceDocument(record, 'qualification-set');
    assertSafeId(record.qualificationSetId, 'qualificationSetId');
    if (record.definitionHash !== expectedHash) {
      throw new EvidenceError(
        'EVIDENCE_INVALID',
        `qualificationSetId ${record.qualificationSetId} declares ${record.definitionHash} but its definition hashes to ${expectedHash}`,
      );
    }
    this.assertSetInternals(record);
    const supersedes = record.supersedesQualificationSetId ?? null;
    if (supersedes !== null) {
      const predecessor = this.readQualificationSet(supersedes);
      // A new identifier is not new evidence: an unchanged successor may not
      // shed a recorded failure. A corrected source or build changes the
      // signature and is therefore allowed.
      if (
        executionBindingSignature(predecessor) ===
          executionBindingSignature(record) &&
        this.hasValidFailure(supersedes)
      ) {
        throw new EvidenceError(
          'EVIDENCE_INVALID',
          `successor ${record.qualificationSetId} repeats the frozen bindings of ${supersedes}, which records a valid failure; change the source, build, workload or budget instead of renaming the set`,
        );
      }
    }
    const file = path.join(
      this.qualificationSetsDirectory,
      `${record.qualificationSetId}.json`,
    );
    writeExclusive(file, `${JSON.stringify(record, null, 2)}\n`);
    return record;
  }

  readQualificationSet(qualificationSetId: string): QualificationSet {
    assertSafeId(qualificationSetId, 'qualificationSetId');
    const file = path.join(
      this.qualificationSetsDirectory,
      `${qualificationSetId}.json`,
    );
    if (!fs.existsSync(file)) {
      throw new EvidenceError(
        'EVIDENCE_REFERENCE',
        `no frozen qualification set ${qualificationSetId} at ${file}`,
      );
    }
    const record = readJson(file) as QualificationSet;
    assertValidEvidenceDocument(record, 'qualification-set');
    const recomputed = qualificationDefinitionHash(record);
    if (recomputed !== record.definitionHash) {
      throw new EvidenceError(
        'EVIDENCE_INVALID',
        `frozen qualification set ${qualificationSetId} no longer matches its definitionHash`,
      );
    }
    return record;
  }

  listQualificationSetIds(): string[] {
    if (!fs.existsSync(this.qualificationSetsDirectory)) {
      return [];
    }
    return fs
      .readdirSync(this.qualificationSetsDirectory)
      .filter((name) => name.endsWith('.json'))
      .map((name) => name.slice(0, -'.json'.length))
      .sort();
  }

  private assertSetInternals(record: QualificationSet): void {
    const variantIds = new Set(
      record.variants.map((variant) => variant.variantId),
    );
    if (variantIds.size !== record.variants.length) {
      throw new EvidenceError(
        'EVIDENCE_INVALID',
        `qualification set ${record.qualificationSetId} repeats a variantId`,
      );
    }
    const slotIds = new Set<string>();
    for (const slot of record.requiredSlots) {
      assertSafeId(slot.requiredSlotId, 'requiredSlotId');
      if (slotIds.has(slot.requiredSlotId)) {
        throw new EvidenceError(
          'EVIDENCE_INVALID',
          `qualification set ${record.qualificationSetId} repeats requiredSlotId ${slot.requiredSlotId}`,
        );
      }
      slotIds.add(slot.requiredSlotId);
      if (!variantIds.has(slot.variantId)) {
        throw new EvidenceError(
          'EVIDENCE_INVALID',
          `required slot ${slot.requiredSlotId} names unknown variant ${slot.variantId}`,
        );
      }
      if (slot.targetId !== record.targetId || slot.cohort !== record.cohort) {
        throw new EvidenceError(
          'EVIDENCE_INVALID',
          `required slot ${slot.requiredSlotId} disagrees with the set target or cohort`,
        );
      }
      if (!record.criterionIds.includes(slot.criterionId)) {
        throw new EvidenceError(
          'EVIDENCE_INVALID',
          `required slot ${slot.requiredSlotId} names criterion ${slot.criterionId} outside the set`,
        );
      }
    }
    const scheduledVariants = new Set(
      record.requiredSlots.map((slot) => slot.variantId),
    );
    for (const variant of record.variants) {
      if (!scheduledVariants.has(variant.variantId)) {
        throw new EvidenceError(
          'EVIDENCE_INVALID',
          `variant ${variant.variantId} has no required slot in ${record.qualificationSetId}`,
        );
      }
    }
    const scheduledCriteria = new Set(
      record.requiredSlots.map((slot) => slot.criterionId),
    );
    for (const criterion of record.criterionIds) {
      if (!scheduledCriteria.has(criterion)) {
        throw new EvidenceError(
          'EVIDENCE_INVALID',
          `criterion ${criterion} has no required slot in ${record.qualificationSetId}`,
        );
      }
    }
    const ruleIds = new Set(
      record.environmentalInvalidationRules.map((rule) => rule.ruleId),
    );
    if (ruleIds.size !== record.environmentalInvalidationRules.length) {
      throw new EvidenceError(
        'EVIDENCE_INVALID',
        `qualification set ${record.qualificationSetId} repeats a ruleId`,
      );
    }
    for (const calibration of record.calibrationRecords) {
      const file = this.runRecordPath(calibration.runRecordId);
      if (!fs.existsSync(file)) {
        throw new EvidenceError(
          'EVIDENCE_REFERENCE',
          `qualification set ${record.qualificationSetId} names missing calibration record ${calibration.runRecordId}`,
        );
      }
      const actual = sha256Digest(fs.readFileSync(file));
      if (actual !== calibration.digest) {
        throw new EvidenceError(
          'EVIDENCE_INVALID',
          `calibration record ${calibration.runRecordId} hashes to ${actual}, not the frozen ${calibration.digest}`,
        );
      }
    }
  }

  /**
   * Every execution-relevant claim a qualification record makes must match the
   * frozen definition it cites: the variant's source and build identity, the
   * budget digest, the workload and the slot. Naming the right set hash is not
   * evidence that the trial ran against the frozen source.
   */
  private qualificationBindingErrors(
    record: RunRecord,
    set: QualificationSet,
  ): string[] {
    const errors: string[] = [];
    const setId = set.qualificationSetId;
    if (
      record.qualificationSetId !== setId ||
      record.qualificationSetDefinitionHash === undefined
    ) {
      errors.push(`record ${record.runRecordId} does not bind ${setId}`);
      return errors;
    }
    if (set.definitionHash !== record.qualificationSetDefinitionHash) {
      errors.push(
        `record ${record.runRecordId} binds ${record.qualificationSetDefinitionHash} but set ${setId} is ${set.definitionHash}`,
      );
    }
    if (set.targetId !== record.targetId || set.cohort !== record.cohort) {
      errors.push(
        `record ${record.runRecordId} target or cohort disagrees with frozen set ${setId}`,
      );
    }
    if (!set.criterionIds.includes(record.criterionId)) {
      errors.push(
        `record ${record.runRecordId} names criterion ${record.criterionId} outside frozen set ${setId}`,
      );
    }
    const variant = set.variants.find(
      (entry) => entry.variantId === record.variantId,
    );
    if (variant === undefined) {
      errors.push(
        `record ${record.runRecordId} names variant ${record.variantId} outside frozen set ${setId}`,
      );
    } else {
      if (variant.sourceCommit !== record.sourceCommit) {
        errors.push(
          `record ${record.runRecordId} ran source ${record.sourceCommit} but frozen variant ${variant.variantId} is ${variant.sourceCommit}`,
        );
      }
      if (record.variantBuildId !== variant.buildId) {
        errors.push(
          `record ${record.runRecordId} ran build ${String(record.variantBuildId)} but frozen variant ${variant.variantId} is ${variant.buildId}`,
        );
      }
      if (record.variantArtifactDigest !== variant.artifactDigest) {
        errors.push(
          `record ${record.runRecordId} ran artifact ${String(record.variantArtifactDigest)} but frozen variant ${variant.variantId} is ${variant.artifactDigest}`,
        );
      }
    }
    if (
      record.frozenBudgetHash !== undefined &&
      record.frozenBudgetHash !== set.budgetManifestHash
    ) {
      errors.push(
        `record ${record.runRecordId} ran budget ${record.frozenBudgetHash} but frozen set ${setId} is ${set.budgetManifestHash}`,
      );
    }
    // A trial that fills no frozen slot would be retained but never scored,
    // which is exactly the hidden attempt the ledger must not have.
    const slotMatches = set.requiredSlots.filter(
      (slot) =>
        slot.variantId === record.variantId &&
        slot.criterionId === record.criterionId &&
        slot.clauseId === record.clauseId &&
        slot.targetId === record.targetId &&
        slot.cohort === record.cohort &&
        slot.repetitionId === record.repetitionId,
    );
    if (slotMatches.length !== 1) {
      errors.push(
        `record ${record.runRecordId} fills ${slotMatches.length} required slots of frozen set ${setId}; exactly one is required`,
      );
    } else if (slotMatches[0]?.workloadId !== record.workloadId) {
      errors.push(
        `record ${record.runRecordId} ran workload ${record.workloadId} but its frozen slot is ${slotMatches[0]?.workloadId}`,
      );
    }
    return errors;
  }

  private assertQualificationBinding(record: RunRecord): void {
    if (record.role !== 'qualification') {
      return;
    }
    const setId = record.qualificationSetId;
    if (setId === null) {
      throw new EvidenceError(
        'EVIDENCE_INVALID',
        'a qualification record must name a frozen qualification set and its definition hash',
      );
    }
    const set = this.readQualificationSet(setId);
    const errors = this.qualificationBindingErrors(record, set);
    if (errors.length > 0) {
      throw new EvidenceError('EVIDENCE_INVALID', errors.join('\n'));
    }
  }

  writeDisposition(record: DispositionRecord): {
    path: string;
    digest: string;
  } {
    assertValidEvidenceDocument(record, 'disposition');
    assertSafeId(record.dispositionRecordId, 'dispositionRecordId');
    const set = this.readQualificationSet(record.qualificationSetId);
    const original = this.readRunRecord(record.runRecordId);
    if (slotOf(original) !== slotOf(record)) {
      throw new EvidenceError(
        'EVIDENCE_INVALID',
        `disposition ${record.dispositionRecordId} does not describe the slot of ${record.runRecordId}`,
      );
    }
    if (
      !set.environmentalInvalidationRules.some(
        (rule) => rule.ruleId === record.ruleId,
      )
    ) {
      throw new EvidenceError(
        'EVIDENCE_INVALID',
        `rule ${record.ruleId} is not predefined by frozen set ${record.qualificationSetId}`,
      );
    }
    // Independent evidence means a separate observation artifact bound to this
    // rule and this trial. The run record, the set definition, the manifest and
    // other dispositions cannot certify their own invalidation.
    const observations = this.observationDigestIndex();
    const cited = record.evidenceDigests.map((digest) => ({
      digest,
      observation: observations.get(digest),
    }));
    const unresolved = cited
      .filter((entry) => entry.observation === undefined)
      .map((entry) => entry.digest);
    if (unresolved.length > 0) {
      throw new EvidenceError(
        'EVIDENCE_REFERENCE',
        `disposition ${record.dispositionRecordId} cites no environmental observation artifact: ${unresolved.join(', ')}`,
      );
    }
    for (const entry of cited) {
      const observation = entry.observation;
      if (observation === undefined) {
        continue;
      }
      if (observation.ruleId !== record.ruleId) {
        throw new EvidenceError(
          'EVIDENCE_INVALID',
          `observation ${observation.observationRecordId} records rule ${observation.ruleId}, not ${record.ruleId}`,
        );
      }
      if (observation.runRecordId !== record.runRecordId) {
        throw new EvidenceError(
          'EVIDENCE_INVALID',
          `observation ${observation.observationRecordId} observes ${observation.runRecordId}, not ${record.runRecordId}`,
        );
      }
      if (slotOf(observation) !== slotOf(record)) {
        throw new EvidenceError(
          'EVIDENCE_INVALID',
          `observation ${observation.observationRecordId} does not describe the slot of ${record.runRecordId}`,
        );
      }
    }
    const existing = this.listDispositions().find(
      (disposition) => disposition.runRecordId === record.runRecordId,
    );
    if (existing !== undefined) {
      throw new EvidenceError(
        'EVIDENCE_INVALID',
        `run record ${record.runRecordId} already has disposition ${existing.dispositionRecordId}`,
      );
    }
    if (record.replacementRunRecordId === record.runRecordId) {
      throw new EvidenceError(
        'EVIDENCE_INVALID',
        `disposition ${record.dispositionRecordId} names itself as the replacement`,
      );
    }
    const replacement = this.readRunRecord(record.replacementRunRecordId);
    if (slotOf(replacement) !== slotOf(record)) {
      throw new EvidenceError(
        'EVIDENCE_INVALID',
        `replacement ${record.replacementRunRecordId} does not fill the same required slot`,
      );
    }
    const matchingSlots = set.requiredSlots.filter(
      (slot) =>
        slot.requiredSlotId === record.requiredSlotId &&
        slot.variantId === record.variantId &&
        slot.criterionId === record.criterionId &&
        slot.clauseId === record.clauseId &&
        slot.targetId === record.targetId &&
        slot.cohort === record.cohort &&
        slot.repetitionId === record.repetitionId,
    );
    if (matchingSlots.length !== 1) {
      throw new EvidenceError(
        'EVIDENCE_REFERENCE',
        `requiredSlotId ${record.requiredSlotId} does not match exactly one frozen slot`,
      );
    }
    const file = path.join(
      this.dispositionsDirectory,
      `${record.dispositionRecordId}.json`,
    );
    const contents = `${JSON.stringify(record, null, 2)}\n`;
    writeExclusive(file, contents);
    return { path: file, digest: sha256Digest(contents) };
  }

  /**
   * Record a separate environmental observation for one trial. It is the only
   * artifact that can support an environmental invalidation, and it is bound to
   * a predefined rule, a frozen set, a recorded trial and that trial's slot.
   */
  writeEnvironmentalObservation(observation: EnvironmentalObservation): {
    path: string;
    digest: string;
  } {
    assertValidEvidenceDocument(observation, 'environmental-observation');
    assertSafeId(observation.observationRecordId, 'observationRecordId');
    const set = this.readQualificationSet(observation.qualificationSetId);
    if (
      !set.environmentalInvalidationRules.some(
        (rule) => rule.ruleId === observation.ruleId,
      )
    ) {
      throw new EvidenceError(
        'EVIDENCE_INVALID',
        `rule ${observation.ruleId} is not predefined by frozen set ${observation.qualificationSetId}`,
      );
    }
    const trial = this.readRunRecord(observation.runRecordId);
    if (trial.role !== 'qualification') {
      throw new EvidenceError(
        'EVIDENCE_INVALID',
        `observation ${observation.observationRecordId} targets ${observation.runRecordId}, which is not a qualification trial`,
      );
    }
    if (slotOf(trial) !== slotOf(observation)) {
      throw new EvidenceError(
        'EVIDENCE_INVALID',
        `observation ${observation.observationRecordId} does not describe the slot of ${observation.runRecordId}`,
      );
    }
    if (trial.attempt !== observation.attempt) {
      throw new EvidenceError(
        'EVIDENCE_INVALID',
        `observation ${observation.observationRecordId} observes attempt ${observation.attempt} but ${observation.runRecordId} is attempt ${trial.attempt}`,
      );
    }
    const file = path.join(
      this.observationsDirectory,
      `${observation.observationRecordId}.json`,
    );
    const contents = `${JSON.stringify(observation, null, 2)}\n`;
    writeExclusive(file, contents);
    return { path: file, digest: sha256Digest(contents) };
  }

  listEnvironmentalObservations(): EnvironmentalObservation[] {
    if (!fs.existsSync(this.observationsDirectory)) {
      return [];
    }
    return fs
      .readdirSync(this.observationsDirectory)
      .filter((name) => name.endsWith('.json'))
      .map((name) => {
        const record = readJson(path.join(this.observationsDirectory, name));
        assertValidEvidenceDocument(record, 'environmental-observation');
        return record as EnvironmentalObservation;
      })
      .sort((left, right) =>
        left.observationRecordId.localeCompare(right.observationRecordId),
      );
  }

  private observationDigestIndex(): Map<string, EnvironmentalObservation> {
    const index = new Map<string, EnvironmentalObservation>();
    if (!fs.existsSync(this.observationsDirectory)) {
      return index;
    }
    for (const name of fs.readdirSync(this.observationsDirectory)) {
      if (!name.endsWith('.json')) {
        continue;
      }
      const buffer = fs.readFileSync(
        path.join(this.observationsDirectory, name),
      );
      const record = JSON.parse(buffer.toString('utf8'));
      assertValidEvidenceDocument(record, 'environmental-observation');
      index.set(sha256Digest(buffer), record as EnvironmentalObservation);
    }
    return index;
  }

  /**
   * An exclusion is valid only while its cited observation resolves and binds
   * this rule and this trial. Scoring and the successor check share this one
   * predicate so a lost observation restores the failure in both paths.
   */
  private dispositionIsBound(
    disposition: DispositionRecord,
    observations: Map<string, EnvironmentalObservation>,
  ): boolean {
    return disposition.evidenceDigests.every((digest) => {
      const observation = observations.get(digest);
      return (
        observation !== undefined &&
        observation.ruleId === disposition.ruleId &&
        observation.runRecordId === disposition.runRecordId &&
        slotOf(observation) === slotOf(disposition)
      );
    });
  }

  /** True when the set still holds a FAIL that no bound disposition excluded. */
  private hasValidFailure(qualificationSetId: string): boolean {
    const observations = this.observationDigestIndex();
    const excluded = new Set(
      this.listDispositions()
        .filter(
          (record) =>
            record.qualificationSetId === qualificationSetId &&
            this.dispositionIsBound(record, observations),
        )
        .map((record) => record.runRecordId),
    );
    return this.listRunRecordIds()
      .map((id) => this.readRunRecord(id))
      .some(
        (record) =>
          record.role === 'qualification' &&
          record.qualificationSetId === qualificationSetId &&
          record.result === 'FAIL' &&
          !excluded.has(record.runRecordId),
      );
  }

  listDispositions(): DispositionRecord[] {
    if (!fs.existsSync(this.dispositionsDirectory)) {
      return [];
    }
    return fs
      .readdirSync(this.dispositionsDirectory)
      .filter((name) => name.endsWith('.json'))
      .map((name) => {
        const record = readJson(path.join(this.dispositionsDirectory, name));
        assertValidEvidenceDocument(record, 'disposition');
        return record as DispositionRecord;
      })
      .sort((left, right) =>
        left.dispositionRecordId.localeCompare(right.dispositionRecordId),
      );
  }

  /**
   * Score a frozen set from the complete ledger. Never selects a best or latest
   * attempt: any non-excluded FAIL keeps the slot failed.
   */
  qualificationLedger(qualificationSetId: string): QualificationLedger {
    const set = this.readQualificationSet(qualificationSetId);
    const manifest = this.readManifest();
    const allRecords = this.listRunRecordIds().map((id) => ({
      id,
      record: this.readRunRecord(id),
    }));
    const findings: string[] = [];
    for (const id of this.manifestGaps()) {
      findings.push(`run record ${id} is absent from the aggregate manifest`);
    }
    for (const id of this.manifestOrphans()) {
      if (manifest.entries[id]?.qualificationSetId === qualificationSetId) {
        findings.push(
          `the manifest lists ${id} for this set but its record file is gone`,
        );
      }
    }
    // A record's own bytes are not authority: the manifest index was written at
    // creation time, so a later edit to role or set membership is visible here.
    for (const { id, record } of allRecords) {
      const entry = manifest.entries[id];
      if (entry === undefined) {
        continue;
      }
      const relevant =
        entry.qualificationSetId === qualificationSetId ||
        record.qualificationSetId === qualificationSetId;
      if (!relevant) {
        continue;
      }
      const mismatch =
        entry.role !== record.role ||
        entry.qualificationSetId !== record.qualificationSetId ||
        entry.criterionId !== record.criterionId ||
        entry.clauseId !== record.clauseId ||
        entry.targetId !== record.targetId ||
        entry.cohort !== record.cohort ||
        entry.variantId !== record.variantId ||
        entry.repetitionId !== record.repetitionId ||
        entry.runId !== record.runId ||
        entry.attempt !== record.attempt;
      if (mismatch) {
        findings.push(
          `run record ${id} no longer matches its aggregate manifest entry`,
        );
      }
    }
    const records = allRecords
      .filter(
        ({ record }) =>
          record.role === 'qualification' &&
          record.qualificationSetId === qualificationSetId,
      )
      .map(({ record }) => record);
    // Scoring re-establishes every execution binding instead of trusting that
    // the write path was used: an edited record is not evidence for this set.
    for (const record of records) {
      for (const error of this.qualificationBindingErrors(record, set)) {
        findings.push(error);
      }
    }
    // A linked successor with unchanged frozen bindings cannot outlive a valid
    // failure in its predecessor by carrying a new identifier.
    let ancestorId = set.supersedesQualificationSetId ?? null;
    const visitedAncestors = new Set<string>();
    for (let depth = 0; ancestorId !== null && depth < 16; depth += 1) {
      if (visitedAncestors.has(ancestorId)) {
        findings.push(`linked predecessor chain revisits ${ancestorId}`);
        break;
      }
      visitedAncestors.add(ancestorId);
      let ancestor: QualificationSet;
      try {
        ancestor = this.readQualificationSet(ancestorId);
      } catch (error) {
        findings.push(
          `linked predecessor ${ancestorId} is unavailable: ${(error as Error).message}`,
        );
        break;
      }
      if (
        executionBindingSignature(ancestor) ===
          executionBindingSignature(set) &&
        this.hasValidFailure(ancestorId)
      ) {
        findings.push(
          `frozen bindings are unchanged from ${ancestorId}, which records a valid failure; the new identifier does not create fresh evidence`,
        );
      }
      ancestorId = ancestor.supersedesQualificationSetId ?? null;
    }
    const dispositions = this.listDispositions().filter(
      (record) => record.qualificationSetId === qualificationSetId,
    );
    // An exclusion counts only while its cited observation still resolves and
    // still binds this rule and this trial; a deleted or edited observation
    // restores the failure rather than silently keeping it excluded.
    const observations = this.observationDigestIndex();
    const exclusionByRun = new Map<string, DispositionRecord>();
    for (const disposition of dispositions) {
      if (!this.dispositionIsBound(disposition, observations)) {
        findings.push(
          `disposition ${disposition.dispositionRecordId} cites no bound environmental observation; ${disposition.runRecordId} is scored from its own record`,
        );
        continue;
      }
      exclusionByRun.set(disposition.runRecordId, disposition);
    }
    const counts = {
      slots: set.requiredSlots.length,
      attempts: records.length,
      excluded: 0,
      failed: 0,
      missing: 0,
    };
    const slots: SlotOutcome[] = [];
    for (const slot of set.requiredSlots) {
      const attempts: SlotAttempt[] = records
        .filter(
          (record) =>
            record.variantId === slot.variantId &&
            record.criterionId === slot.criterionId &&
            record.clauseId === slot.clauseId &&
            record.targetId === slot.targetId &&
            record.cohort === slot.cohort &&
            record.repetitionId === slot.repetitionId,
        )
        .map((record) => {
          const exclusion = exclusionByRun.get(record.runRecordId);
          return {
            runRecordId: record.runRecordId,
            attempt: record.attempt,
            result: record.result,
            excluded: exclusion !== undefined,
            dispositionRecordId: exclusion?.dispositionRecordId ?? null,
            ruleId: exclusion?.ruleId ?? null,
          };
        })
        .sort((left, right) => left.attempt - right.attempt);
      counts.excluded += attempts.filter((attempt) => attempt.excluded).length;
      const effective = attempts.filter((attempt) => !attempt.excluded);
      let status: RunResult | 'MISSING';
      if (effective.length === 0) {
        status = 'MISSING';
        counts.missing += 1;
      } else if (effective.some((attempt) => attempt.result === 'FAIL')) {
        status = 'FAIL';
      } else if (
        effective.some((attempt) => attempt.result === 'UNQUALIFIED')
      ) {
        status = 'UNQUALIFIED';
      } else if (effective.some((attempt) => attempt.result === 'BLOCKED')) {
        status = 'BLOCKED';
      } else {
        status = 'PASS';
      }
      if (status === 'FAIL') {
        counts.failed += 1;
      }
      slots.push({
        requiredSlotId: slot.requiredSlotId,
        variantId: slot.variantId,
        criterionId: slot.criterionId,
        clauseId: slot.clauseId,
        targetId: slot.targetId,
        cohort: slot.cohort,
        repetitionId: slot.repetitionId,
        status,
        attempts,
      });
    }
    const assigned = slots.reduce(
      (total, slot) => total + slot.attempts.length,
      0,
    );
    if (assigned !== records.length) {
      const unassigned = records
        .filter(
          (record) =>
            !slots.some((slot) =>
              slot.attempts.some(
                (attempt) => attempt.runRecordId === record.runRecordId,
              ),
            ),
        )
        .map((record) => record.runRecordId);
      findings.push(
        `${records.length - assigned} qualification record(s) fill no required slot: ${unassigned.join(', ')}`,
      );
    }
    // Symmetry: a paired comparison is only made from matched trials. If one
    // side's earlier attempt was invalidated and the other side's stands, the
    // two sides are comparing different attempt numbers; and an attempt
    // invalidated on both sides must cite one rule, since the environment was
    // shared.
    const groups = new Map<string, SlotOutcome[]>();
    for (const slot of slots) {
      const key = [
        slot.criterionId,
        slot.clauseId,
        slot.targetId,
        slot.repetitionId,
      ].join('|');
      const group = groups.get(key) ?? [];
      group.push(slot);
      groups.set(key, group);
    }
    for (const [key, group] of groups) {
      if (group.length < 2) {
        continue;
      }
      const firstUsable = group.map((slot) => {
        const usable = slot.attempts.filter((attempt) => !attempt.excluded);
        return usable.length === 0
          ? null
          : Math.min(...usable.map((attempt) => attempt.attempt));
      });
      const distinct = new Set(firstUsable.filter((value) => value !== null));
      if (distinct.size > 1) {
        const detail = group
          .map((slot, index) => `${slot.variantId}=${firstUsable[index]}`)
          .join(', ');
        findings.push(
          `paired slots ${key} have no matched attempt (${detail}); one side's earlier trial was excluded`,
        );
      }
      const rulesByAttempt = new Map<number, Set<string>>();
      for (const slot of group) {
        for (const attempt of slot.attempts) {
          if (!attempt.excluded || attempt.ruleId === null) {
            continue;
          }
          const rules =
            rulesByAttempt.get(attempt.attempt) ?? new Set<string>();
          rules.add(attempt.ruleId);
          rulesByAttempt.set(attempt.attempt, rules);
        }
      }
      for (const [attempt, rules] of rulesByAttempt) {
        if (rules.size > 1) {
          findings.push(
            `paired slots ${key} excluded attempt ${attempt} under different rules: ${[...rules].sort().join(', ')}`,
          );
        }
      }
    }
    let overall: RunResult;
    if (slots.length === 0) {
      overall = 'BLOCKED';
    } else if (slots.some((slot) => slot.status === 'FAIL')) {
      overall = 'FAIL';
    } else if (slots.some((slot) => slot.status === 'UNQUALIFIED')) {
      overall = 'UNQUALIFIED';
    } else if (slots.some((slot) => slot.status !== 'PASS')) {
      overall = 'BLOCKED';
    } else {
      overall = 'PASS';
    }
    if (overall === 'PASS' && findings.length > 0) {
      overall = 'BLOCKED';
    }
    return {
      qualificationSetId,
      definitionHash: set.definitionHash,
      overall,
      slots,
      counts,
      findings,
    };
  }
}

export function createEvidenceStore(root?: string): EvidenceStore {
  return new EvidenceStore(root);
}
