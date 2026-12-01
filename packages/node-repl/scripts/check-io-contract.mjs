#!/usr/bin/env node
/**
 * Contract snapshot checker for the experimental node-repl I/O surface.
 *
 * It reads the canonical type declarations, the live MCP tool registrations and
 * the declared bridge shape, then compares them with the committed snapshot and
 * its candidate producer/read/fixture mappings. It is development infrastructure
 * only: it never executes MCP work, never writes acceptance evidence and never
 * sets or implies qualification.
 *
 * Usage:
 *   node scripts/check-io-contract.mjs                  # development drift check
 *   node scripts/check-io-contract.mjs --require-complete
 *   node scripts/check-io-contract.mjs --update
 *   node scripts/check-io-contract.mjs --print-surface
 *   node scripts/check-io-contract.mjs --require-complete --verbose
 */
import fs from 'node:fs';
import path from 'node:path';
import { createRequire } from 'node:module';
import { fileURLToPath } from 'node:url';

const require = createRequire(import.meta.url);
const ts = require('typescript');

const PACKAGE_ROOT = path.resolve(
  path.dirname(fileURLToPath(import.meta.url)),
  '..',
);
const TYPES_PATH = 'src/io/types.ts';
const SNAPSHOT_PATH = 'tests/io/fixtures/contracts/snapshot.json';
const STATUSES = new Set([
  'implemented',
  'intentionally-unavailable',
  'unfinished',
  'unresolved',
]);
const GATES = {
  errorTriggerPrecedenceAudit: {
    status: 'unfinished',
    reason:
      'The API-01 error trigger and precedence matrix is not yet declared.',
  },
  semanticReadSiteAudit: {
    status: 'unfinished',
    reason:
      'Semantic producer and read-site audit for every exported property is not yet declared; lexical candidates are not proof.',
  },
};

const toPosix = (value) => value.split(path.sep).join('/');
const normalizeText = (value) => value.replace(/\s+/g, ' ').trim();
const compareText = (left, right) => (left < right ? -1 : left > right ? 1 : 0);

function fail(message) {
  process.stderr.write(`io-contract: ${message}\n`);
  process.exit(2);
}

function hasExport(node) {
  return Boolean(
    node.modifiers?.some(
      (modifier) => modifier.kind === ts.SyntaxKind.ExportKeyword,
    ),
  );
}

const unwrap = (node) => {
  let current = node;
  while (current && ts.isParenthesizedTypeNode(current)) current = current.type;
  return current;
};

function literalTag(node) {
  if (!node || !ts.isTypeLiteralNode(node)) return null;
  for (const member of node.members) {
    if (!ts.isPropertySignature(member) || !member.name || !member.type)
      continue;
    const type = unwrap(member.type);
    if (!ts.isLiteralTypeNode(type)) continue;
    if (
      ts.isIdentifier(member.name) &&
      member.name.text === 'kind' &&
      ts.isStringLiteral(type.literal)
    ) {
      return type.literal.text;
    }
    if (ts.isIdentifier(member.name) && member.name.text === 'ok') {
      if (type.literal.kind === ts.SyntaxKind.TrueKeyword) return 'ok';
      if (type.literal.kind === ts.SyntaxKind.FalseKeyword) return 'error';
    }
  }
  return null;
}

function collectShape(node, prefix, out) {
  const current = unwrap(node);
  if (!current) return;
  if (ts.isTypeLiteralNode(current)) {
    for (const member of current.members) {
      if (!ts.isPropertySignature(member) || !member.name) continue;
      if (!ts.isIdentifier(member.name) && !ts.isStringLiteral(member.name))
        continue;
      const property = `${prefix}.${member.name.text}`;
      out.properties.add(property);
      if (member.type) collectShape(member.type, property, out);
    }
    return;
  }
  if (ts.isUnionTypeNode(current)) {
    const tagged = [];
    const rest = [];
    for (const member of current.types) {
      const unwrapped = unwrap(member);
      const tag = literalTag(unwrapped);
      if (tag === null) rest.push(unwrapped);
      else tagged.push([unwrapped, tag]);
    }
    for (const [member, tag] of tagged) {
      const variant = `${prefix}.${tag}`;
      out.variants.add(variant);
      collectShape(member, variant, out);
    }
    for (const member of rest) collectShape(member, prefix, out);
    return;
  }
  if (ts.isIntersectionTypeNode(current)) {
    for (const member of current.types) collectShape(member, prefix, out);
    return;
  }
  if (ts.isArrayTypeNode(current)) {
    collectShape(current.elementType, `${prefix}[]`, out);
  }
}

function parseTypes() {
  const absolute = path.join(PACKAGE_ROOT, TYPES_PATH);
  if (!fs.existsSync(absolute)) fail(`missing ${TYPES_PATH}`);
  const text = fs.readFileSync(absolute, 'utf8');
  const source = ts.createSourceFile(
    TYPES_PATH,
    text,
    ts.ScriptTarget.Latest,
    true,
    ts.ScriptKind.TS,
  );
  const declarations = new Map();
  const types = [];
  const shapes = { properties: new Set(), variants: new Set() };

  const typeParameters = (node) =>
    (node.typeParameters ?? []).map((parameter) =>
      normalizeText(parameter.getText(source)),
    );
  const heritage = (node) =>
    (node.heritageClauses ?? []).flatMap((clause) =>
      clause.types.map((type) => normalizeText(type.getText(source))),
    );
  const memberSurface = (member) => {
    if (
      ts.isPropertySignature(member) &&
      member.name &&
      ts.isIdentifier(member.name)
    ) {
      return {
        name: member.name.text,
        optional: Boolean(member.questionToken),
        type: member.type
          ? normalizeText(member.type.getText(source))
          : 'unknown',
      };
    }
    if (
      ts.isMethodSignature(member) &&
      member.name &&
      ts.isIdentifier(member.name)
    ) {
      return {
        name: member.name.text,
        optional: Boolean(member.questionToken),
        signature: normalizeText(member.getText(source)),
      };
    }
    return null;
  };

  for (const statement of source.statements) {
    if (!hasExport(statement)) continue;
    if (ts.isInterfaceDeclaration(statement)) {
      const name = statement.name.text;
      const entry = {
        name,
        kind: 'interface',
        typeParameters: typeParameters(statement),
        heritage: heritage(statement),
        members: statement.members.map(memberSurface).filter(Boolean),
      };
      for (const member of statement.members) {
        if (!ts.isPropertySignature(member) || !member.name || !member.type)
          continue;
        if (!ts.isIdentifier(member.name) && !ts.isStringLiteral(member.name))
          continue;
        const property = `${name}.${member.name.text}`;
        shapes.properties.add(property);
        collectShape(member.type, property, shapes);
      }
      declarations.set(name, statement);
      types.push(entry);
      continue;
    }
    if (ts.isTypeAliasDeclaration(statement)) {
      const name = statement.name.text;
      types.push({
        name,
        kind: 'type',
        typeParameters: typeParameters(statement),
        type: normalizeText(statement.type.getText(source)),
      });
      collectShape(statement.type, name, shapes);
      declarations.set(name, statement);
      continue;
    }
    if (ts.isVariableStatement(statement)) {
      for (const declaration of statement.declarationList.declarations) {
        if (!ts.isIdentifier(declaration.name)) continue;
        declarations.set(declaration.name.text, statement);
        types.push({
          name: declaration.name.text,
          kind: 'const',
          initializer: declaration.initializer
            ? normalizeText(declaration.initializer.getText(source))
            : null,
        });
      }
      continue;
    }
    if (ts.isFunctionDeclaration(statement) && statement.name) {
      types.push({
        name: statement.name.text,
        kind: 'function',
        typeParameters: typeParameters(statement),
        signature: normalizeText(statement.getText(source)),
      });
      continue;
    }
    if (ts.isClassDeclaration(statement) && statement.name) {
      types.push({
        name: statement.name.text,
        kind: 'class',
        typeParameters: typeParameters(statement),
        heritage: heritage(statement),
        signature: normalizeText(statement.getText(source)),
      });
    }
  }

  types.sort((left, right) => compareText(left.name, right.name));

  const literalValues = (name) => {
    const declaration = declarations.get(name);
    if (
      declaration &&
      ts.isTypeAliasDeclaration(declaration) &&
      ts.isUnionTypeNode(declaration.type)
    ) {
      const values = [];
      for (const member of declaration.type.types) {
        if (ts.isLiteralTypeNode(member) && ts.isStringLiteral(member.literal))
          values.push(member.literal.text);
      }
      return values.sort(compareText);
    }
    return null;
  };

  const errors = [];
  const errorsDeclaration = declarations.get('ERROR_CODES');
  if (errorsDeclaration && ts.isVariableStatement(errorsDeclaration)) {
    for (const declaration of errorsDeclaration.declarationList.declarations) {
      const initializer = ts.isAsExpression(declaration.initializer)
        ? declaration.initializer.expression
        : declaration.initializer;
      if (!initializer || !ts.isArrayLiteralExpression(initializer)) continue;
      for (const element of initializer.elements) {
        if (ts.isStringLiteral(element)) errors.push(element.text);
      }
    }
  }
  errors.sort(compareText);

  const capabilities = literalValues('CapabilityName');
  if (capabilities === null)
    fail('CapabilityName is not a string literal union');

  return {
    source,
    declarations,
    types,
    errors,
    capabilities,
    properties: [...shapes.properties].sort(compareText),
    variants: [...shapes.variants].sort(compareText),
  };
}

function collectTools() {
  const found = new Map();
  const walk = (directory) => {
    for (const entry of fs.readdirSync(directory, { withFileTypes: true })) {
      if (entry.name === 'node_modules' || entry.name.startsWith('.')) continue;
      const absolute = path.join(directory, entry.name);
      if (entry.isDirectory()) {
        walk(absolute);
        continue;
      }
      if (!entry.name.endsWith('.ts') || entry.name.endsWith('.test.ts'))
        continue;
      const relative = toPosix(path.relative(PACKAGE_ROOT, absolute));
      const text = fs.readFileSync(absolute, 'utf8');
      const pattern = /registerTool\s*\(\s*['"]([A-Za-z0-9_.-]+)['"]/g;
      for (const match of text.matchAll(pattern)) {
        if (!found.has(match[1])) found.set(match[1], relative);
      }
    }
  };
  walk(path.join(PACKAGE_ROOT, 'src'));
  return [...found.entries()].sort((left, right) =>
    compareText(left[0], right[0]),
  );
}

function collectBridgePaths(parsed) {
  const paths = [];
  const resolveInterface = (name) => {
    const node = parsed.declarations.get(name);
    return node && ts.isInterfaceDeclaration(node) ? node : null;
  };
  const walkInterface = (node, prefix, seen) => {
    if (seen.has(node.name.text)) return;
    const nextSeen = new Set(seen).add(node.name.text);
    for (const member of node.members) {
      if (
        ts.isMethodSignature(member) &&
        member.name &&
        ts.isIdentifier(member.name)
      ) {
        paths.push(`${prefix}.${member.name.text}`);
        continue;
      }
      if (
        !ts.isPropertySignature(member) ||
        !member.name ||
        !ts.isIdentifier(member.name)
      )
        continue;
      const segment = `${prefix}.${member.name.text}`;
      if (member.type && ts.isTypeLiteralNode(member.type)) {
        walkInterface(
          {
            name: { text: `${node.name.text}.${segment}` },
            members: member.type.members,
          },
          segment,
          nextSeen,
        );
        continue;
      }
      if (
        member.type &&
        ts.isTypeReferenceNode(member.type) &&
        member.type.typeName &&
        ts.isIdentifier(member.type.typeName)
      ) {
        const target = resolveInterface(member.type.typeName.text);
        if (target) {
          walkInterface(target, segment, nextSeen);
          continue;
        }
      }
      paths.push(segment);
    }
  };
  const root = resolveInterface('NodeReplBridge');
  if (!root) fail('NodeReplBridge interface is missing');
  walkInterface(root, 'nodeRepl', new Set());
  return [...new Set(paths)].sort(compareText);
}

function buildSurface() {
  const parsed = parseTypes();
  const tools = collectTools();
  const bridgePaths = collectBridgePaths(parsed);
  return {
    schemaVersion: 2,
    sources: { types: TYPES_PATH, tools: 'src/**/*.ts (registerTool)' },
    surface: {
      types: parsed.types,
      errors: parsed.errors,
      capabilities: parsed.capabilities,
      tools: tools.map(([name]) => name),
      bridges: [{ name: 'NodeReplBridge', paths: bridgePaths }],
      properties: parsed.properties,
      variants: parsed.variants,
    },
    gates: GATES,
    toolProducers: Object.fromEntries(tools),
  };
}

function expectedKeys(surface) {
  return {
    errors: surface.errors,
    capabilities: surface.capabilities,
    tools: surface.tools,
    bridge: surface.bridges[0]?.paths ?? [],
    fields: surface.properties ?? [],
    unions: surface.variants ?? [],
  };
}

function tokenFor(category, key) {
  if (category === 'fields' || category === 'unions' || category === 'bridge') {
    return key.slice(key.lastIndexOf('.') + 1).replace(/\[\]$/, '');
  }
  return key;
}

function checkPath(root, relative, label) {
  if (typeof relative !== 'string' || relative.length === 0)
    return `${label}: path is not a string`;
  if (path.isAbsolute(relative) || relative.split('/').includes('..')) {
    return `${label}: path must stay inside the package (${relative})`;
  }
  const absolute = path.join(root, relative);
  if (!fs.existsSync(absolute) || !fs.statSync(absolute).isFile())
    return `${label}: missing ${relative}`;
  return null;
}

function validateMappings(surface, mappings) {
  const expected = expectedKeys(surface);
  const problems = [];
  const unfinished = [];
  const unresolved = [];
  const fixtureGaps = [];
  for (const [category, keys] of Object.entries(expected)) {
    const entries = mappings[category];
    if (!entries || typeof entries !== 'object') {
      problems.push(`${category}: no mapping table`);
      continue;
    }
    const expectedSet = new Set(keys);
    for (const key of keys) {
      if (!(key in entries))
        problems.push(`${category}: missing mapping for ${key}`);
    }
    for (const key of Object.keys(entries)) {
      if (!expectedSet.has(key))
        problems.push(
          `${category}: stale mapping for ${key} (not in the surface)`,
        );
    }
    for (const [key, entry] of Object.entries(entries)) {
      if (!expectedSet.has(key)) continue;
      const label = `${category}.${key}`;
      if (!entry || typeof entry !== 'object') {
        problems.push(`${label}: entry is not an object`);
        continue;
      }
      if (!STATUSES.has(entry.status))
        problems.push(
          `${label}: invalid status ${JSON.stringify(entry.status)}`,
        );
      if (entry.status === 'unfinished')
        unfinished.push(`${label}${entry.reason ? `: ${entry.reason}` : ''}`);
      if (entry.status === 'unresolved') {
        if (typeof entry.reason !== 'string' || entry.reason.length === 0) {
          problems.push(`${label}: unresolved entry needs a reason`);
        }
        unresolved.push(`${label}${entry.reason ? `: ${entry.reason}` : ''}`);
      }
      if (entry.status === 'implemented' && entry.fixture === null) {
        fixtureGaps.push(`${label}${entry.reason ? `: ${entry.reason}` : ''}`);
      }
      if (
        entry.status === 'implemented' ||
        entry.status === 'intentionally-unavailable' ||
        entry.status === 'unfinished'
      ) {
        if (typeof entry.producer !== 'string')
          problems.push(`${label}: producer is required`);
        if (
          !Array.isArray(entry.readCandidates) ||
          entry.readCandidates.length === 0
        ) {
          problems.push(`${label}: at least one read candidate is required`);
        }
        if (
          entry.status !== 'implemented' &&
          (typeof entry.reason !== 'string' || entry.reason.length === 0)
        ) {
          problems.push(`${label}: a reason is required for ${entry.status}`);
        }
        if (
          entry.status === 'implemented' &&
          entry.fixture === null &&
          (typeof entry.reason !== 'string' || entry.reason.length === 0)
        ) {
          problems.push(
            `${label}: a reason is required when an implemented item has no fixture`,
          );
        }
        if (
          entry.status === 'implemented' &&
          typeof entry.fixture === 'string' &&
          !(
            entry.fixture.startsWith('tests/') ||
            /\.(test|spec)\./.test(entry.fixture)
          )
        ) {
          problems.push(
            `${label}: fixture ${entry.fixture} is not a test path`,
          );
        }
        if (typeof entry.proof !== 'string' || entry.proof.length === 0)
          problems.push(`${label}: proof label is required`);
      }
      const paths = [];
      if (typeof entry.producer === 'string')
        paths.push(['producer', entry.producer]);
      for (const [index, site] of (Array.isArray(entry.readCandidates)
        ? entry.readCandidates
        : []
      ).entries()) {
        paths.push([`readCandidates[${index}]`, site]);
      }
      for (const [index, site] of (Array.isArray(entry.constructionCandidates)
        ? entry.constructionCandidates
        : []
      ).entries()) {
        paths.push([`constructionCandidates[${index}]`, site]);
      }
      if (typeof entry.fixture === 'string')
        paths.push(['fixture', entry.fixture]);
      for (const [field, relative] of paths) {
        const problem = checkPath(PACKAGE_ROOT, relative, `${label}.${field}`);
        if (problem) {
          problems.push(problem);
          continue;
        }
        if (entry.status === 'implemented') {
          const text = fs.readFileSync(
            path.join(PACKAGE_ROOT, relative),
            'utf8',
          );
          const token = tokenFor(category, key);
          if (!text.includes(token))
            problems.push(
              `${label}.${field}: ${relative} does not mention ${token}`,
            );
        }
      }
    }
  }
  return { problems, unfinished, unresolved, fixtureGaps };
}

function diffSurface(committed, generated) {
  const problems = [];
  const compare = (category, left, right) => {
    const leftSet = new Set(left);
    const rightSet = new Set(right);
    for (const key of leftSet)
      if (!rightSet.has(key))
        problems.push(`${category}: removed from source: ${key}`);
    for (const key of rightSet)
      if (!leftSet.has(key))
        problems.push(`${category}: added in source: ${key}`);
  };
  const left = committed.surface ?? {};
  const right = generated.surface ?? {};
  compare(
    'types',
    (left.types ?? []).map((entry) => entry.name),
    (right.types ?? []).map((entry) => entry.name),
  );
  compare('errors', left.errors ?? [], right.errors ?? []);
  compare('capabilities', left.capabilities ?? [], right.capabilities ?? []);
  compare('tools', left.tools ?? [], right.tools ?? []);
  compare(
    'bridge',
    left.bridges?.[0]?.paths ?? [],
    right.bridges?.[0]?.paths ?? [],
  );
  compare('properties', left.properties ?? [], right.properties ?? []);
  compare('variants', left.variants ?? [], right.variants ?? []);
  const leftTypes = new Map(
    (left.types ?? []).map((entry) => [entry.name, entry]),
  );
  const rightTypes = new Map(
    (right.types ?? []).map((entry) => [entry.name, entry]),
  );
  for (const [name, entry] of leftTypes) {
    const next = rightTypes.get(name);
    if (!next) continue;
    if (
      JSON.stringify(entry.heritage ?? []) !==
      JSON.stringify(next.heritage ?? [])
    ) {
      problems.push(`types: heritage changed for ${name}`);
    }
    if (
      JSON.stringify(entry.typeParameters ?? []) !==
      JSON.stringify(next.typeParameters ?? [])
    ) {
      problems.push(`types: type parameters changed for ${name}`);
    }
    if (
      JSON.stringify(entry.members ?? null) !==
      JSON.stringify(next.members ?? null)
    ) {
      problems.push(`types: member shape changed for ${name}`);
    }
    if (
      JSON.stringify(entry.type ?? null) !== JSON.stringify(next.type ?? null)
    ) {
      problems.push(`types: alias text changed for ${name}`);
    }
  }
  return problems;
}

function orderedMappings(mappings) {
  const result = {};
  for (const category of Object.keys(mappings).sort(compareText)) {
    result[category] = {};
    for (const key of Object.keys(mappings[category]).sort(compareText))
      result[category][key] = mappings[category][key];
  }
  return result;
}

function gateProblems(gates) {
  const problems = [];
  for (const [name, gate] of Object.entries(gates ?? {})) {
    if (gate?.status !== 'implemented') {
      problems.push(
        `${name}: ${gate?.status ?? 'missing'}${gate?.reason ? ` (${gate.reason})` : ''}`,
      );
    }
  }
  return problems;
}

async function formatSnapshot(absolutePath, value) {
  const { format, resolveConfig } = await import('prettier');
  const config = (await resolveConfig(absolutePath)) ?? {};
  return format(`${JSON.stringify(value, null, 2)}\n`, {
    ...config,
    parser: 'json',
  });
}

async function main() {
  const update = process.argv.includes('--update');
  const printSurface = process.argv.includes('--print-surface');
  const requireComplete = process.argv.includes('--require-complete');
  const verbose = process.argv.includes('--verbose');
  const generated = buildSurface();
  if (printSurface) {
    process.stdout.write(`${JSON.stringify(generated, null, 2)}\n`);
    return;
  }
  const snapshotAbsolute = path.join(PACKAGE_ROOT, SNAPSHOT_PATH);
  let committed = null;
  if (fs.existsSync(snapshotAbsolute))
    committed = JSON.parse(fs.readFileSync(snapshotAbsolute, 'utf8'));
  const mappings = committed?.mappings ?? {};

  if (update) {
    const expected = expectedKeys(generated.surface);
    const next = orderedMappings(mappings);
    const added = [];
    const dropped = [];
    for (const [category, keys] of Object.entries(expected)) {
      if (!next[category]) next[category] = {};
      const expectedSet = new Set(keys);
      for (const key of Object.keys(next[category])) {
        if (!expectedSet.has(key)) {
          dropped.push(`${category}.${key}`);
          delete next[category][key];
        }
      }
      for (const key of keys) {
        if (!(key in next[category])) {
          next[category][key] = {
            status: 'unresolved',
            reason: 'new surface item; mapping needs triage',
            proof: 'unmapped',
          };
          added.push(`${category}.${key}`);
        }
      }
    }
    const nextSnapshot = {
      ...generated,
      gates: committed?.gates ?? generated.gates,
      mappings: next,
    };
    fs.mkdirSync(path.dirname(snapshotAbsolute), { recursive: true });
    fs.writeFileSync(
      snapshotAbsolute,
      await formatSnapshot(snapshotAbsolute, nextSnapshot),
    );
    process.stdout.write(`io-contract: snapshot updated (${SNAPSHOT_PATH})\n`);
    process.stdout.write(
      `io-contract: ${added.length} new unresolved mappings, ${dropped.length} stale mappings dropped\n`,
    );
    for (const key of added)
      process.stdout.write(`io-contract: triage ${key}\n`);
    for (const key of dropped)
      process.stdout.write(`io-contract: dropped ${key}\n`);
    process.stdout.write('io-contract: NOT QUALIFICATION\n');
    return;
  }

  if (committed === null) fail(`missing ${SNAPSHOT_PATH}; run with --update`);

  const drift = diffSurface(committed, generated);
  const { problems, unfinished, unresolved, fixtureGaps } = validateMappings(
    generated.surface,
    mappings,
  );
  const gates = committed.gates ?? generated.gates;
  const gateIssues = gateProblems(gates);
  const counts = Object.entries(expectedKeys(generated.surface)).map(
    ([category, keys]) => `${category} ${keys.length}`,
  );

  process.stdout.write(
    'io-contract: development drift check (not qualification)\n',
  );
  process.stdout.write(
    `io-contract: surface ${drift.length === 0 ? 'matches source' : `${drift.length} drift item(s)`}\n`,
  );
  for (const item of drift)
    process.stdout.write(`io-contract: drift ${item}\n`);
  process.stdout.write(`io-contract: mapping scope ${counts.join(', ')}\n`);
  process.stdout.write(
    `io-contract: declared gaps: ${unfinished.length} unfinished, ${unresolved.length} unresolved, ${fixtureGaps.length} fixture gaps\n`,
  );
  for (const item of problems)
    process.stdout.write(`io-contract: mapping error ${item}\n`);
  if (verbose) {
    for (const item of unfinished)
      process.stdout.write(`io-contract: unfinished ${item}\n`);
    for (const item of unresolved)
      process.stdout.write(`io-contract: unresolved ${item}\n`);
    for (const item of fixtureGaps)
      process.stdout.write(`io-contract: fixture gap ${item}\n`);
    for (const item of gateIssues)
      process.stdout.write(`io-contract: gate ${item}\n`);
  }
  process.stdout.write(
    'io-contract: candidate sites are lexical mentions, not semantic proof.\n',
  );
  process.stdout.write(
    'io-contract: NOT QUALIFICATION; this checker never runs MCP work or acceptance.\n',
  );

  if (drift.length > 0 || problems.length > 0) {
    process.exitCode = 1;
    return;
  }
  if (requireComplete) {
    const blockers =
      unfinished.length +
      unresolved.length +
      fixtureGaps.length +
      gateIssues.length;
    if (blockers > 0) {
      process.stdout.write(
        `io-contract: REQUIRE-COMPLETE refused: ${blockers} declared gap(s)\n`,
      );
      const emit = (items, label) => {
        const limit = verbose ? items.length : Math.min(20, items.length);
        for (const item of items.slice(0, limit))
          process.stdout.write(`io-contract: ${label} ${item}\n`);
        if (items.length > limit) {
          process.stdout.write(
            `io-contract: ${label} ... ${items.length - limit} more (use --verbose)\n`,
          );
        }
      };
      emit(unfinished, 'unfinished');
      emit(unresolved, 'unresolved');
      emit(fixtureGaps, 'fixture gap');
      emit(gateIssues, 'gate');
      process.exitCode = 1;
    } else {
      process.stdout.write(
        'io-contract: REQUIRE-COMPLETE: mapping categories and gates are complete\n',
      );
    }
  }
}

await main();
