/**
 * @license
 * Copyright 2026 Qwen Team
 * SPDX-License-Identifier: Apache-2.0
 */

import { spawnSync } from 'node:child_process';
import fs from 'node:fs';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { describe, expect, expectTypeOf, it } from 'vitest';

import { CAPABILITY_NAMES, ERROR_CODES } from '../../src/io/types.js';
import type {
  ArtifactManifest,
  ArtifactOrigin,
  ArtifactReceipt,
  BoundedOutput,
  GapPage,
  OperationError,
  Owner,
  ResponseMetadata,
  ResponseSessionContext,
  TimingCoverage,
  CmdFileSpec,
  CopySpec,
  DesktopLease,
  EndpointRef,
  ErrorCode,
  FileSink,
  FileSource,
  NodeReplBridge,
  OperationDescriptor,
  OperationStreams,
  PipeConnection,
  StartRequest,
  StreamRef,
} from '../../src/io/types.js';
import { decodePage } from '../../src/io/output/decoder.js';
import {
  DATA_FRAME_MAX,
  decodeHeader,
  encodeFrame,
  encodeHeader,
  FRAME_TYPE,
  HEADER_LEN,
} from '../../src/io/frame-codec.js';
import {
  PresentationBudget,
  renderLinesPage,
} from '../../src/io/output/render.js';
import {
  EXACT_U64_MAX,
  isArtifactOrigin,
  isArtifactReceipt,
  isBoundedOutput,
  isExactU64,
  isGapPage,
  isOperationError,
  isOwner,
  isRequestId,
  isResponseMetadata,
  isResponseSessionContext,
  isStreamSelector,
  isStreamTarget,
  isToolResultEnvelope,
  parseExactU64Input,
  parseRequestIdTimestamp,
  REQUEST_ID_MAX_LENGTH,
  type StructuralLimits,
  type ToolResultEnvelopeShape,
} from '../../src/io/validation.js';
import {
  DEVELOPMENT_STUB_MARKER,
  developmentStub,
  developmentStubBridge,
} from './fixtures/contracts/development-stub.js';
import { startCapBroker } from './fixtures/cap/harness.js';
import { createRecipeFixtures } from './recipes/fixtures.js';
import { droppedLookupRecipe } from './recipes/dropped-lookup.js';
import { fileCopyRecipe } from './recipes/file-copy.js';
import { linearPipelineRecipe } from './recipes/linear-pipeline.js';
import { lostInventoryRecipe } from './recipes/lost-inventory.js';
import { postResetArtifactRecipe } from './recipes/post-reset-artifact.js';
import { previewTeeRecipe } from './recipes/preview-tee.js';
import { requestReplyRecipe } from './recipes/request-reply.js';
import { retainedAcceptRecipe } from './recipes/retained-accept.js';
import { terminalRecipe } from './recipes/terminal.js';

const LIMITS: StructuralLimits = {
  maxPreviewStreams: 4,
  maxGapRanges: 2,
  maxAlternatives: 2,
};

const UUID_V7 = '0190c3a4-5b6d-7e8f-9a0b-1c2d3e4f5a6b';
const RETRY_ID = 'r1.1760000000000.0123456789abcdef0123456789abcdef';
const RETRY_RANDOM = '0123456789abcdef0123456789abcdef';

function owner(overrides: Partial<Owner> = {}): Owner {
  return {
    hostId: '<host-id>',
    brokerInstance: '<broker-instance>',
    sessionId: '<session-id>',
    generation: 1,
    ...overrides,
  };
}

function timingCoverage(
  overrides: Partial<TimingCoverage> = {},
): TimingCoverage {
  return {
    state: 'complete',
    reason: null,
    indexedThrough: 0,
    retainedRecords: 0,
    retainedBytes: 0,
    residentBytes: 0,
    ...overrides,
  };
}

function gapPage(overrides: Partial<GapPage> = {}): GapPage {
  return {
    streamNumber: 1,
    direction: 'out',
    ranges: [],
    nextCursor: null,
    truncated: false,
    retainedRanges: 0,
    ...overrides,
  };
}

function operationOrigin(): ArtifactOrigin {
  return {
    requestId: UUID_V7,
    owner: owner(),
    workerIncarnation: '<worker-incarnation>',
    streamNumber: 1,
    direction: 'out',
    kind: 'operation',
    operationId: '<operation-id>',
    name: 'stdout',
  };
}

function endpointOrigin(): ArtifactOrigin {
  return {
    requestId: UUID_V7,
    owner: owner(),
    workerIncarnation: null,
    streamNumber: 2,
    direction: 'out',
    kind: 'endpoint',
    endpointId: '<endpoint-id>',
    endpointKind: 'pipe-connection',
  };
}

function receipt(overrides: Partial<ArtifactReceipt> = {}): ArtifactReceipt {
  return {
    receiptId: '<receipt-id>',
    artifactId: '<artifact-id>',
    hostId: '<host-id>',
    installationId: '<installation-id>',
    origin: operationOrigin(),
    byteRange: { start: 0, end: 0 },
    state: 'complete',
    digest: { algorithm: 'sha-256', hex: 'a'.repeat(64) },
    mediaType: 'application/octet-stream',
    localPath: '<fixture-dir>/out.bin',
    pinnedUntil: null,
    expiresAt: '2026-01-03T03:04:05Z',
    retentionDeadline: 1,
    releasedAt: null,
    ...overrides,
  };
}

type PreviewStream = BoundedOutput['streams'][number];

function previewStream(overrides: Partial<PreviewStream> = {}): PreviewStream {
  return {
    name: 'stdout',
    cursor: 0,
    text: '<preview>',
    encoding: 'utf8',
    truncated: false,
    disposition: 'complete',
    gaps: null,
    render: 'raw',
    renderedText: null,
    timingCoverage: timingCoverage(),
    ...overrides,
  };
}

function boundedOutput(
  streams: PreviewStream[] = [previewStream()],
): BoundedOutput {
  return { streams, budget: { bytes: 9, estimatedTokens: 3 } };
}

function metadata(
  session: ResponseSessionContext | null = null,
): ResponseMetadata {
  return {
    serverTime: '2026-01-02T03:04:05.678Z',
    utcOffsetMinutes: -300,
    visibleText: '<visible>',
    session,
  };
}

function sessionContext(
  overrides: Partial<ResponseSessionContext> = {},
): ResponseSessionContext {
  return {
    owner: owner(),
    state: 'open',
    expiresAt: '2026-01-02T04:04:05Z',
    ...overrides,
  };
}

function operationError(
  overrides: Partial<OperationError> = {},
): OperationError {
  return {
    code: 'ARGUMENT_INVALID',
    phase: 'admission',
    message: '<message>',
    retryable: false,
    ...overrides,
  };
}

describe('canonical error set', () => {
  it('exports the reviewed closed set without a merged unknown-or-expired code', () => {
    expect(ERROR_CODES).toHaveLength(73);
    expect(new Set(ERROR_CODES).size).toBe(ERROR_CODES.length);
    expect(ERROR_CODES).not.toContain('UNKNOWN_OR_EXPIRED');
    expect(ERROR_CODES).toEqual(
      expect.arrayContaining([
        'FRAME_TOO_LARGE',
        'PROTOCOL_VIOLATION',
        'RESPONSE_TOO_LARGE',
        'REQUEST_CONFLICT',
        'CONSUMER_MODE_CONFLICT',
        'ARTIFACT_RELEASED',
      ]),
    );
  });

  it('rejects a code outside the closed set', () => {
    expect(
      isOperationError(operationError({ code: 'NOT_A_CODE' as never }), LIMITS),
    ).toBe(false);
  });

  it('rejects a capability outside the closed union', () => {
    expect(CAPABILITY_NAMES).toHaveLength(26);
    expect(new Set(CAPABILITY_NAMES).size).toBe(26);
    expect(CAPABILITY_NAMES).toContain('io.shell');
    expect(
      isOperationError(operationError({ capability: 'io.shell' }), LIMITS),
    ).toBe(true);
    expect(
      isOperationError(
        operationError({ capability: 'unknown-capability' as never }),
        LIMITS,
      ),
    ).toBe(false);
  });
});

describe('exact integers', () => {
  it('accepts safe unsigned integers at the boundary only', () => {
    expect(isExactU64(0)).toBe(true);
    expect(isExactU64(EXACT_U64_MAX)).toBe(true);
    expect(isExactU64(-1)).toBe(false);
    expect(isExactU64(1.5)).toBe(false);
    expect(isExactU64(Number.NaN)).toBe(false);
    expect(isExactU64(Number.POSITIVE_INFINITY)).toBe(false);
    expect(isExactU64(EXACT_U64_MAX + 1)).toBe(false);
    expect(isExactU64('1')).toBe(false);
  });

  it('parses input numbers and decimal strings without rounding', () => {
    expect(parseExactU64Input(42)).toBe(42);
    expect(parseExactU64Input('42')).toBe(42);
    expect(parseExactU64Input('9007199254740991')).toBe(EXACT_U64_MAX);
    expect(parseExactU64Input('9007199254740992')).toBeNull();
    expect(parseExactU64Input('-1')).toBeNull();
    expect(parseExactU64Input('1.0')).toBeNull();
    expect(parseExactU64Input('')).toBeNull();
    expect(parseExactU64Input(' 1')).toBeNull();
    expect(parseExactU64Input('0x10')).toBeNull();
  });
});

describe('request identity syntax', () => {
  it('parses UUIDv7 and the equivalent retry envelope without a clock', () => {
    expect(isRequestId(UUID_V7)).toBe(true);
    expect(parseRequestIdTimestamp(UUID_V7)).toBe(parseInt('0190c3a45b6d', 16));
    expect(isRequestId(UUID_V7.toUpperCase())).toBe(true);
    expect(parseRequestIdTimestamp(UUID_V7.toUpperCase())).toBe(
      parseInt('0190c3a45b6d', 16),
    );
    expect(isRequestId(RETRY_ID)).toBe(true);
    expect(parseRequestIdTimestamp(RETRY_ID)).toBe(1760000000000);
    expect(isRequestId(`r1.0.${RETRY_RANDOM}`)).toBe(true);
    expect(parseRequestIdTimestamp(`r1.0.${RETRY_RANDOM}`)).toBe(0);
    expect(isRequestId(`r1.${EXACT_U64_MAX}.${RETRY_RANDOM}`)).toBe(true);
    expect(parseRequestIdTimestamp(`r1.${EXACT_U64_MAX}.${RETRY_RANDOM}`)).toBe(
      EXACT_U64_MAX,
    );
  });

  it('rejects malformed and overlong identities', () => {
    expect(REQUEST_ID_MAX_LENGTH).toBe(52);
    const overlong = `${RETRY_ID}aaaa`;
    expect(overlong.length).toBeGreaterThan(REQUEST_ID_MAX_LENGTH);
    for (const value of [
      '',
      'not-time-bearing',
      'request-id',
      'r1.0176000000000000.0123456789abcdef0123456789abcdef',
      'r1.9007199254740992.0123456789abcdef0123456789abcdef',
      'r1.1.0123456789ABCDEF0123456789abcdef',
      'r1.1.0123456789abcdef0123456789abcde',
      'r1.1.0123456789abcdef0123456789abcdef0',
      '0190c3a4-5b6d-4e8f-9a0b-1c2d3e4f5a6b',
      '0190c3a4-5b6d-7e8f-0a0b-1c2d3e4f5a6b',
      '0190c3a4-5b6d-7e8f-9a0b-1c2d3e4f5a6',
      overlong,
      42,
      null,
    ]) {
      expect(isRequestId(value)).toBe(false);
      expect(parseRequestIdTimestamp(value)).toBeNull();
    }
  });
});

describe('owners and response metadata', () => {
  it('validates owner fields and generation', () => {
    expect(isOwner(owner())).toBe(true);
    expect(isOwner(owner({ generation: 0 }))).toBe(false);
    expect(isOwner(owner({ sessionId: '' }))).toBe(false);
    expect(isOwner({ hostId: '<host-id>' })).toBe(false);
  });

  it('keeps a closed descriptor expiry null and a non-closed expiry present', () => {
    expect(
      isResponseSessionContext(
        sessionContext({ state: 'closed', expiresAt: null }),
      ),
    ).toBe(true);
    expect(
      isResponseSessionContext(
        sessionContext({ state: 'closed', expiresAt: '2026-01-02T04:04:05Z' }),
      ),
    ).toBe(false);
    expect(
      isResponseSessionContext(
        sessionContext({ state: 'expired', expiresAt: '2026-01-02T04:04:05Z' }),
      ),
    ).toBe(true);
    expect(
      isResponseSessionContext(
        sessionContext({ state: 'open', expiresAt: null }),
      ),
    ).toBe(false);
  });

  it('validates metadata without requiring a session context', () => {
    expect(isResponseMetadata(metadata())).toBe(true);
    expect(isResponseMetadata(metadata(sessionContext()))).toBe(true);
    expect(isResponseMetadata({ ...metadata(), utcOffsetMinutes: 0.5 })).toBe(
      false,
    );
    expect(
      isResponseMetadata({ ...metadata(), serverTime: '2026-01-02 03:04:05Z' }),
    ).toBe(false);
    expect(isResponseMetadata({ ...metadata(), visibleText: 7 })).toBe(false);
  });
});

describe('stream selectors and targets', () => {
  it('requires exactly one selector address', () => {
    expect(
      isStreamSelector({
        operation: '<operation-id>',
        streamNumber: 1,
        direction: 'out',
      }),
    ).toBe(true);
    expect(
      isStreamSelector({
        endpointId: '<endpoint-id>',
        streamNumber: 1,
        direction: 'in',
      }),
    ).toBe(true);
    expect(
      isStreamSelector({
        operation: '<operation-id>',
        endpointId: '<endpoint-id>',
        streamNumber: 1,
        direction: 'out',
      }),
    ).toBe(false);
    expect(isStreamSelector({ streamNumber: 1, direction: 'out' })).toBe(false);
    expect(
      isStreamSelector({
        operation: '<operation-id>',
        streamNumber: '1',
        direction: 'out',
      }),
    ).toBe(false);
  });

  it('keeps a target discriminant exclusive', () => {
    expect(
      isStreamTarget({
        kind: 'stream',
        selector: {
          operation: '<operation-id>',
          streamNumber: 1,
          direction: 'out',
        },
      }),
    ).toBe(true);
    expect(
      isStreamTarget({ kind: 'endpoint', endpointId: '<endpoint-id>' }),
    ).toBe(true);
    expect(
      isStreamTarget({
        kind: 'endpoint',
        endpointId: '<endpoint-id>',
        selector: {
          operation: '<operation-id>',
          streamNumber: 1,
          direction: 'out',
        },
      }),
    ).toBe(false);
    expect(isStreamTarget({ kind: 'other' })).toBe(false);
  });
});

describe('artifact origin and receipt', () => {
  it('accepts one provenance branch and rejects mixed identities', () => {
    expect(isArtifactOrigin(operationOrigin())).toBe(true);
    expect(isArtifactOrigin(endpointOrigin())).toBe(true);
    expect(
      isArtifactOrigin({ ...operationOrigin(), endpointId: '<endpoint-id>' }),
    ).toBe(false);
    expect(isArtifactOrigin({ ...endpointOrigin(), name: 'stdout' })).toBe(
      false,
    );
    expect(isArtifactOrigin({ ...operationOrigin(), direction: 'in' })).toBe(
      false,
    );
    expect(isArtifactOrigin({ ...operationOrigin(), kind: 'other' })).toBe(
      false,
    );
  });

  it('requires the receipt host to match the immutable origin owner', () => {
    expect(isArtifactReceipt(receipt())).toBe(true);
    expect(isArtifactReceipt(receipt({ hostId: '<other-host>' }))).toBe(false);
    expect(
      isArtifactReceipt({
        ...receipt(),
        byteRange: { start: 1, end: 4 },
      } as unknown as ArtifactReceipt),
    ).toBe(false);
    expect(isArtifactReceipt({ ...receipt(), state: 'unknown' as never })).toBe(
      false,
    );
  });

  it('keeps expiry null exactly while the retention deadline is unresolved', () => {
    expect(
      isArtifactReceipt(receipt({ retentionDeadline: null, expiresAt: null })),
    ).toBe(true);
    expect(isArtifactReceipt(receipt({ retentionDeadline: null }))).toBe(false);
    expect(isArtifactReceipt(receipt({ expiresAt: null }))).toBe(false);
  });
});

describe('bounded output', () => {
  it('keeps raw and lines rendering mutually exclusive', () => {
    expect(isBoundedOutput(boundedOutput(), LIMITS)).toBe(true);
    expect(
      isBoundedOutput(
        boundedOutput([
          previewStream({
            render: 'lines',
            text: '',
            renderedText: '<rendered>',
          }),
        ]),
        LIMITS,
      ),
    ).toBe(true);
    expect(
      isBoundedOutput(
        boundedOutput([
          previewStream({
            render: 'lines',
            text: '<raw>',
            renderedText: '<rendered>',
          }),
        ]),
        LIMITS,
      ),
    ).toBe(false);
    expect(
      isBoundedOutput(
        boundedOutput([
          previewStream({ render: 'raw', renderedText: '<rendered>' }),
        ]),
        LIMITS,
      ),
    ).toBe(false);
  });

  it('validates measured budget accounting without imposing a cap', () => {
    expect(
      isBoundedOutput(
        {
          ...boundedOutput(),
          budget: { bytes: 0, estimatedTokens: 0.5 },
        },
        LIMITS,
      ),
    ).toBe(true);
    expect(
      isBoundedOutput(
        { ...boundedOutput(), budget: { bytes: 1.5, estimatedTokens: 0 } },
        LIMITS,
      ),
    ).toBe(false);
    expect(
      isBoundedOutput(
        { ...boundedOutput(), budget: { bytes: 0, estimatedTokens: -1 } },
        LIMITS,
      ),
    ).toBe(false);
  });

  it('rejects an over-bound stream list before inspecting its elements', () => {
    const streams = new Array<PreviewStream>(3);
    Object.defineProperty(streams, 0, {
      enumerable: true,
      get() {
        throw new Error('stream element was inspected');
      },
    });
    const value = { streams, budget: { bytes: 0, estimatedTokens: 0 } };
    expect(() =>
      isBoundedOutput(value, { ...LIMITS, maxPreviewStreams: 2 }),
    ).not.toThrow();
    expect(isBoundedOutput(value, { ...LIMITS, maxPreviewStreams: 2 })).toBe(
      false,
    );
  });
});

describe('gap pages', () => {
  it('validates records and rejects an over-bound range list before reading it', () => {
    expect(isGapPage(gapPage(), LIMITS)).toBe(true);
    expect(
      isGapPage(
        gapPage({
          ranges: [
            {
              streamNumber: 1,
              direction: 'out',
              start: 0,
              end: 4,
              cause: 'stream-reset',
            },
          ],
        }),
        LIMITS,
      ),
    ).toBe(true);
    expect(
      isGapPage(
        gapPage({
          ranges: [
            {
              streamNumber: 1,
              direction: 'out',
              start: 0,
              end: 4,
              cause: 'other' as never,
            },
          ],
        }),
        LIMITS,
      ),
    ).toBe(false);

    const ranges = new Array<GapPage['ranges'][number]>(3);
    Object.defineProperty(ranges, 0, {
      enumerable: true,
      get() {
        throw new Error('range element was inspected');
      },
    });
    const overBound = { ...gapPage(), ranges };
    expect(() => isGapPage(overBound, LIMITS)).not.toThrow();
    expect(isGapPage(overBound, LIMITS)).toBe(false);
  });
});

describe('result envelope', () => {
  it('separates the success and error members', () => {
    expect(
      isToolResultEnvelope(
        { ok: true, response: metadata(), result: { value: 1 } },
        LIMITS,
      ),
    ).toBe(true);
    expect(
      isToolResultEnvelope(
        {
          ok: false,
          response: metadata(sessionContext()),
          error: operationError(),
        },
        LIMITS,
      ),
    ).toBe(true);
    expect(
      isToolResultEnvelope({ ok: true, response: metadata() }, LIMITS),
    ).toBe(false);
    expect(
      isToolResultEnvelope(
        {
          ok: true,
          response: metadata(),
          result: {},
          error: operationError(),
        },
        LIMITS,
      ),
    ).toBe(false);
    expect(
      isToolResultEnvelope(
        {
          ok: false,
          response: metadata(),
          error: operationError(),
          result: {},
        },
        LIMITS,
      ),
    ).toBe(false);
  });

  it('exposes operation and status as unvalidated unknowns', () => {
    const envelope = {
      ok: false as const,
      response: metadata(),
      error: operationError(),
      operation: {},
      status: 7,
    };
    expect(isToolResultEnvelope(envelope, LIMITS)).toBe(true);
    expectTypeOf<
      ToolResultEnvelopeShape['operation']
    >().toEqualTypeOf<unknown>();
    expectTypeOf<ToolResultEnvelopeShape['status']>().toEqualTypeOf<unknown>();
    expectTypeOf<ToolResultEnvelopeShape['result']>().toEqualTypeOf<unknown>();
  });

  it('bounds optional error payloads', () => {
    expect(
      isToolResultEnvelope(
        {
          ok: false,
          response: metadata(),
          error: operationError({
            alternatives: ['<one>', '<two>', '<three>'],
          }),
        },
        LIMITS,
      ),
    ).toBe(false);
    expect(
      isToolResultEnvelope(
        { ok: false, response: metadata(), error: operationError() },
        { ...LIMITS, maxAlternatives: 0 },
      ),
    ).toBe(true);
    expect(
      isToolResultEnvelope(
        {
          ok: false,
          response: metadata(),
          error: operationError({ retryable: 'no' as never }),
        },
        LIMITS,
      ),
    ).toBe(false);
  });
});

describe('development fixtures', () => {
  it('labels the bridge as a stub and keeps unavailable surfaces explicit', async () => {
    expect(DEVELOPMENT_STUB_MARKER).toContain('not execution evidence');
    expect(developmentStub.bridge).toBe(developmentStubBridge);
    await expect(developmentStubBridge.desktop.status()).rejects.toThrow(
      DEVELOPMENT_STUB_MARKER,
    );
  });

  it('runs every documented recipe against the development stub', async () => {
    const stub = developmentStub;
    stub.reset();
    const fixtures = createRecipeFixtures(
      undefined,
      stub.initialSessionHandle(),
    );

    stub.reset();
    await requestReplyRecipe(stub.bridge, fixtures);
    stub.reset();
    await fileCopyRecipe(stub.bridge, fixtures);
    stub.reset();
    await previewTeeRecipe(stub.bridge, fixtures);
    stub.reset();
    await terminalRecipe(stub.bridge, fixtures);
    stub.reset();
    await retainedAcceptRecipe(stub.bridge, fixtures, stub);
    stub.reset();
    await linearPipelineRecipe(stub.bridge, stub, fixtures);
    stub.reset();
    await droppedLookupRecipe(stub.bridge, stub, fixtures);
    stub.reset();
    await lostInventoryRecipe(stub.bridge, stub, fixtures, stub);
    stub.reset();
    await postResetArtifactRecipe(stub.bridge, stub, fixtures, stub);
  });

  it('exports every documented recipe as a compiled function', () => {
    for (const recipe of [
      requestReplyRecipe,
      fileCopyRecipe,
      previewTeeRecipe,
      terminalRecipe,
      retainedAcceptRecipe,
      linearPipelineRecipe,
      droppedLookupRecipe,
      lostInventoryRecipe,
      postResetArtifactRecipe,
    ]) {
      expect(typeof recipe).toBe('function');
    }
  });

  it('discriminates identity, offsets, receipt origin and bounded cleanup', async () => {
    const stub = developmentStub;
    stub.reset();
    const listener = await stub.bridge.io.pipe.listen({
      requestId: stub.bridge.io.newRequestId(),
      endpoint: { kind: 'local', name: 'stub-discrimination' },
      consumerMode: 'retained',
    });
    const acceptSpec = {
      requestId: stub.bridge.io.newRequestId(),
      deadlineMs: 30_000,
      consumerMode: 'retained' as const,
    };
    const pending = listener.accept(acceptSpec);
    const client = await stub.bridge.io.pipe.connect({
      requestId: stub.bridge.io.newRequestId(),
      endpoint: { kind: 'local', name: 'stub-discrimination' },
    });
    const server = await pending;

    const replay = await listener.accept(acceptSpec);
    expect(replay.endpoint.endpointId).toBe(server.endpoint.endpointId);
    expect(replay.streamNumber).toBe(server.streamNumber);

    await expect(
      client.writeBytes({
        writeId: 'offset-probe',
        offset: 1,
        bytes: Uint8Array.from([1]),
      }),
    ).rejects.toMatchObject({ code: 'STREAM_OFFSET_MISMATCH' });

    const payload = new TextEncoder().encode('abc');
    const accepted = await client.writeBytes({
      writeId: 'payload',
      offset: 0,
      bytes: payload,
    });
    expect(accepted.acceptedBytes).toBe(3);
    expect(accepted.nextOffset).toBe(3);
    const replayed = await client.writeBytes({
      writeId: 'payload',
      offset: 0,
      bytes: payload,
    });
    expect(replayed.replayed).toBe(true);

    const page = await server.readRetained({
      cursor: 0,
      maxBytes: 8,
      decoder: 'utf-8',
    });
    expect(page.data).toBe('abc');

    const record = await stub.io_lookup({ requestId: acceptSpec.requestId });
    if (!record.ok || record.result.lookupKind !== 'endpoint') {
      throw new Error('the accepted request did not resolve to an endpoint');
    }
    const capture = record.result.endpoint.capture;
    expect(capture?.origin.kind).toBe('endpoint');
    if (capture?.origin.kind === 'endpoint') {
      expect(capture.origin.endpointId).toBe(server.endpoint.endpointId);
      expect(capture.origin).not.toHaveProperty('operationId');
    }

    stub.setPendingCleanup(server.endpoint.endpointId, true);
    const unproved = await server.close({ drainDeadlineMs: 1_000 });
    expect(unproved.closed).toBe(false);
    expect(unproved.pendingCleanup).toContain(server.endpoint.endpointId);
    stub.setPendingCleanup(server.endpoint.endpointId, false);
    await listener.close({ closeConnections: true });
  });
});

describe('purity', () => {
  it('does not mutate inspected input', () => {
    const value = receipt();
    const before = JSON.stringify(value);
    expect(isArtifactReceipt(value)).toBe(true);
    expect(JSON.stringify(value)).toBe(before);
  });
});

// ---- Acceptance cases -----------------------------------------------------
//
// API-01.1 and API-02.1 (ACCEPTANCE.md:199-200). Each evidence item is an
// assertion here or a produced artifact the assertion reads; product behavior is
// reused from the existing cases above and the recipe stubs rather than
// re-implemented.

const PACKAGE_ROOT = path.resolve(
  path.dirname(fileURLToPath(import.meta.url)),
  '..',
  '..',
);
const SNAPSHOT_PATH = path.join(
  PACKAGE_ROOT,
  'tests',
  'io',
  'fixtures',
  'contracts',
  'snapshot.json',
);
function readText(absolute: string): string {
  return fs.readFileSync(absolute, 'utf8');
}

function snapshotMappings(): Record<
  string,
  Record<string, Record<string, unknown>>
> {
  return (
    JSON.parse(readText(SNAPSHOT_PATH)) as {
      mappings: Record<string, Record<string, Record<string, unknown>>>;
    }
  ).mappings;
}

/** Every declared path in a mapping row must exist and be repository-relative. */
function assertMappingPathsExist(row: Record<string, unknown>, label: string) {
  const paths: string[] = [];
  if (typeof row['producer'] === 'string') paths.push(row['producer']);
  if (typeof row['fixture'] === 'string') paths.push(row['fixture']);
  for (const key of ['constructionCandidates', 'readCandidates'])
    for (const value of (row[key] as unknown[] | undefined) ?? [])
      if (typeof value === 'string') paths.push(value);
  for (const relative of paths) {
    expect(path.isAbsolute(relative), `${label} uses an absolute path`).toBe(
      false,
    );
    expect(
      fs.existsSync(path.join(PACKAGE_ROOT, relative)),
      `${label} names a missing file ${relative}`,
    ).toBe(true);
  }
}

describe('API-01.1 published contract snapshot', () => {
  it('API-01.1 matches the snapshot, producer/read sites and fixture coverage', () => {
    const checker = spawnSync(
      process.execPath,
      ['scripts/check-io-contract.mjs'],
      { cwd: PACKAGE_ROOT, encoding: 'utf8' },
    );
    const output = `${checker.stdout ?? ''}${checker.stderr ?? ''}`;
    expect(checker.status, output).toBe(0);
    expect(output).toContain('surface matches source');
    expect(output).toMatch(
      /declared gaps: 0 unfinished, 0 unresolved, 0 fixture gaps/,
    );

    const mappings = snapshotMappings();
    expect(Object.keys(mappings).length).toBeGreaterThan(0);
    let implemented = 0;
    for (const [category, entries] of Object.entries(mappings))
      for (const [key, row] of Object.entries(entries)) {
        expect(
          ['implemented', 'intentionally-unavailable'],
          `${category}.${key} is not resolved`,
        ).toContain(row['status']);
        if (row['status'] !== 'implemented') continue;
        implemented += 1;
        expect(
          typeof row['producer'],
          `${category}.${key} has no producer`,
        ).toBe('string');
        const reads =
          (row['readCandidates'] as unknown[] | undefined)?.length ?? 0;
        expect(reads, `${category}.${key} has no read site`).toBeGreaterThan(0);
        expect(typeof row['proof'], `${category}.${key} has no proof`).toBe(
          'string',
        );
        assertMappingPathsExist(row, `${category}.${key}`);
      }
    expect(implemented).toBeGreaterThan(100);
  });

  it('API-01.1 renders UTF-16LE U+4E0A with LF, split code units and split CRLF', () => {
    const bytes = Buffer.from([0x0a, 0x4e, 0x0a, 0x00]);
    const page = decodePage(bytes, 'utf-16le', {
      final: true,
      withOffsets: true,
    });
    expect(page.text).toBe('\u4e0a\n');
    expect(page.bytesConsumed).toBe(4);
    expect(page.charByteLengths).toEqual([2, 2]);

    // A page split after the code unit leaves the trailing LF half undecoded:
    // the cursor stops on the character boundary and the next page owns it.
    const splitAt = decodePage(bytes.subarray(0, 3), 'utf-16le', {
      final: false,
      withOffsets: true,
    });
    expect(splitAt.text).toBe('\u4e0a');
    expect(splitAt.bytesConsumed).toBe(2);
    expect(splitAt.text).not.toContain('\uFFFD');
    const rest = decodePage(bytes.subarray(2), 'utf-16le', {
      final: true,
      withOffsets: true,
    });
    expect(rest.text).toBe('\n');
    expect(rest.bytesConsumed).toBe(2);

    // Lines mode keeps the delimiter and invents no observation time unless a
    // sample covers the byte that completed the line.
    const plain = renderLinesPage(
      page,
      new PresentationBudget(64, 64),
      null,
      true,
    );
    expect(plain.text).toBe('\u4e0a\n');
    expect(plain.blocked).toBeNull();
    const stamped = renderLinesPage(
      page,
      new PresentationBudget(64, 64),
      {
        at: () => ({ utcMilliseconds: 1_700_000_000_000, utcOffsetMinutes: 0 }),
      },
      true,
    );
    expect(stamped.text).toMatch(/^\u4e0a\[\d{2}:\d{2}:\d{2}\.\d{3}\] \n$/);

    // A trailing CR before the LF has not arrived stays undecided.
    const first = decodePage(Buffer.from('a\r'), 'utf-8', {
      final: false,
      withOffsets: true,
    });
    const firstLine = renderLinesPage(
      first,
      new PresentationBudget(64, 64),
      null,
      false,
    );
    expect(firstLine).toMatchObject({
      text: 'a',
      bytesConsumed: 1,
      blocked: null,
    });
    // A page that is only the undecided CR stops as incomplete input.
    const crOnly = decodePage(Buffer.from('\r'), 'utf-8', {
      final: false,
      withOffsets: true,
    });
    expect(
      renderLinesPage(crOnly, new PresentationBudget(64, 64), null, false),
    ).toMatchObject({
      text: '',
      bytesConsumed: 0,
      blocked: 'incomplete-input',
    });
    const second = decodePage(Buffer.from('\nb'), 'utf-8', {
      final: true,
      withOffsets: true,
    });
    const secondLine = renderLinesPage(
      second,
      new PresentationBudget(64, 64),
      null,
      true,
    );
    expect(secondLine.text).toBe('\nb');
    expect(secondLine.bytesConsumed).toBe(2);
  });

  it('API-01.1 keeps lines-mode text empty and renderedText visible without timing', () => {
    for (const reason of ['disabled', 'missing-sidecar'] as const)
      for (const state of ['unavailable', 'partial'] as const)
        expect(
          isBoundedOutput(
            boundedOutput([
              previewStream({
                render: 'lines',
                text: '',
                renderedText: '<rendered>',
                timingCoverage: timingCoverage({ state, reason }),
              }),
            ]),
            LIMITS,
          ),
        ).toBe(true);
    // An empty decoded payload still renders an empty string, not null.
    expect(
      isBoundedOutput(
        boundedOutput([
          previewStream({
            render: 'lines',
            text: '',
            renderedText: '',
            timingCoverage: timingCoverage({
              state: 'complete',
              reason: null,
              indexedThrough: 0,
            }),
          }),
        ]),
        LIMITS,
      ),
    ).toBe(true);
    expect(
      isBoundedOutput(
        boundedOutput([
          previewStream({ render: 'lines', text: '', renderedText: null }),
        ]),
        LIMITS,
      ),
    ).toBe(false);
  });

  it('API-01.1 keeps one tagged origin shared by the receipt and the manifest', () => {
    expectTypeOf<ArtifactManifest['origin']>().toEqualTypeOf<
      ArtifactReceipt['origin']
    >();
    expect(isArtifactOrigin(receipt().origin)).toBe(true);
    const operationBranch = operationOrigin();
    const endpointBranch = endpointOrigin();
    expect(isArtifactOrigin(operationBranch)).toBe(true);
    expect(isArtifactOrigin(endpointBranch)).toBe(true);
    // A standalone endpoint never fabricates an operation identity or name.
    expect(endpointBranch).not.toHaveProperty('operationId');
    expect(endpointBranch).not.toHaveProperty('name');
  });

  it('API-01.1 keeps response.session present as null and closed expiry null', () => {
    const empty = metadata();
    expect('session' in empty).toBe(true);
    expect(empty.session).toBeNull();
    expect(isResponseMetadata(empty)).toBe(true);
    expect(
      isResponseSessionContext(
        sessionContext({ state: 'closed', expiresAt: null }),
      ),
    ).toBe(true);
    expect(
      isResponseSessionContext(
        sessionContext({ state: 'expired', expiresAt: '2026-01-02T04:04:05Z' }),
      ),
    ).toBe(true);
    expect(
      isResponseSessionContext(
        sessionContext({ state: 'closed', expiresAt: '2026-01-02T04:04:05Z' }),
      ),
    ).toBe(false);
  });

  it('API-01.1 keeps a single lookup-miss channel', async () => {
    const stub = developmentStub;
    stub.reset();
    const missed = await stub.io_lookup({ requestId: RETRY_ID });
    expect(missed.ok).toBe(true);
    if (!missed.ok) throw missed.error;
    expect(missed.result.lookupKind).toBe('unknown-or-expired');
    if (missed.result.lookupKind !== 'unknown-or-expired')
      throw new Error('a missing lookup ID must be one successful outcome');
    expect(missed.result.requestId).toBe(RETRY_ID);
    expect(Object.prototype.hasOwnProperty.call(missed, 'error')).toBe(false);
    expect(ERROR_CODES).not.toContain('UNKNOWN_OR_EXPIRED');
  });

  it('API-01.1 applies the documented consumer-mode precedence', async () => {
    const stub = developmentStub;
    stub.reset();
    const listener = await stub.bridge.io.pipe.listen({
      requestId: stub.bridge.io.newRequestId(),
      endpoint: { kind: 'local', name: 'api-01-mode' },
      consumerMode: 'retained',
    });
    const acceptSpec = Object.freeze({
      requestId: stub.bridge.io.newRequestId(),
      deadlineMs: 30_000,
      consumerMode: 'retained' as const,
    });
    const pending = listener.accept(acceptSpec);
    const client = await stub.bridge.io.pipe.connect({
      requestId: stub.bridge.io.newRequestId(),
      endpoint: { kind: 'local', name: 'api-01-mode' },
    });
    const server = await pending;

    // An identical retained retry resolves its recorded outcome.
    await expect(listener.accept(acceptSpec)).resolves.toMatchObject({
      streamNumber: server.streamNumber,
    });
    // The same requestId with changed parameters is a request conflict.
    await expect(
      listener.accept({ ...acceptSpec, deadlineMs: 2_000 }),
    ).rejects.toMatchObject({ code: 'REQUEST_CONFLICT' });
    await expect(
      listener.accept({ ...acceptSpec, consumerMode: 'live' }),
    ).rejects.toMatchObject({ code: 'REQUEST_CONFLICT' });
    // Only a fresh request conflicting with the live listener is a mode
    // conflict, and an unknown mode is a structural argument error.
    await expect(
      listener.accept({
        requestId: stub.bridge.io.newRequestId(),
        consumerMode: 'live',
      }),
    ).rejects.toMatchObject({ code: 'CONSUMER_MODE_CONFLICT' });
    await expect(
      listener.accept({
        requestId: stub.bridge.io.newRequestId(),
        consumerMode: 'bogus' as never,
      }),
    ).rejects.toMatchObject({ code: 'ARGUMENT_INVALID' });

    await client.writeBytes({
      writeId: 'api-01-mode',
      offset: 0,
      bytes: Uint8Array.from([1]),
    });
    await expect(server.close({})).resolves.toMatchObject({ closed: true });
    await expect(listener.close({})).resolves.toMatchObject({ closed: true });
  });

  it('API-01.1 keeps three distinct oversize boundaries', () => {
    const header = (payloadLength: number) => ({
      frameType: FRAME_TYPE.DATA,
      direction: 'out' as const,
      streamNumber: 1,
      byteOffset: 0,
      payloadLength,
      incarnationEpoch: 1,
    });
    // A locally constructed frame above its class cap never reaches the wire,
    // and the next legal frame still encodes: the sender stays usable.
    expect(() =>
      encodeFrame(header(DATA_FRAME_MAX + 1), Buffer.alloc(DATA_FRAME_MAX + 1)),
    ).toThrowError(expect.objectContaining({ code: 'FRAME_TOO_LARGE' }));
    expect(encodeFrame(header(2), Buffer.from('ab')).length).toBe(
      HEADER_LEN + 2,
    );
    // A received frame whose declared length exceeds its class cap is a
    // protocol violation, a different boundary from the local refusal.
    expect(() =>
      decodeHeader(encodeHeader(header(DATA_FRAME_MAX + 1))),
    ).toThrowError(expect.objectContaining({ code: 'PROTOCOL_VIOLATION' }));
    // An over-large managed envelope is its own code again.
    expect(ERROR_CODES).toContain('RESPONSE_TOO_LARGE');
  });
});

const RECIPE_SOURCES = [
  'linear-pipeline.ts',
  'request-reply.ts',
  'file-copy.ts',
  'preview-tee.ts',
  'terminal.ts',
  'dropped-lookup.ts',
  'lost-inventory.ts',
  'post-reset-artifact.ts',
  'retained-accept.ts',
].map((name) => path.join(PACKAGE_ROOT, 'tests', 'io', 'recipes', name));

function bridgeMemberNames(): Set<string> {
  const names = new Set<string>();
  for (const surface of [
    developmentStubBridge.io,
    developmentStubBridge.desktop,
    developmentStubBridge.process,
  ])
    for (const key of Object.keys(surface)) names.add(key);
  return names;
}

describe('tool input validation is structured for every tool', () => {
  it('returns ARGUMENT_INVALID, never INTERNAL, for a rejected argument', async () => {
    const broker = await startCapBroker({ native: false });
    try {
      const listed = await broker.client.listTools();
      const checked: string[] = [];
      for (const tool of listed.tools) {
        const schema = tool.inputSchema as {
          properties?: Record<string, unknown>;
          required?: readonly string[];
        };
        const required = schema.required ?? [];
        if (required.length === 0) continue;
        const reply = await broker.client.callTool({
          name: tool.name,
          arguments: {},
        });
        const envelope = reply.structuredContent as
          | { ok: boolean; error?: { code: string; dimension?: string } }
          | undefined;
        expect(envelope, tool.name).toBeDefined();
        expect(envelope!.ok, tool.name).toBe(false);
        expect(envelope!.error?.code, tool.name).toBe('ARGUMENT_INVALID');
        // The rejected field is named, not inferred from prose.
        expect(Object.keys(schema.properties ?? {})).toContain(
          String(envelope!.error?.dimension).split('.')[0],
        );
        checked.push(tool.name);
      }
      // Every tool family with a required field was exercised.
      expect(checked.length).toBeGreaterThan(10);
      expect(checked).toEqual(
        expect.arrayContaining([
          'io_run',
          'io_read',
          'io_write',
          'io_pipe_accept',
          'drain_begin',
          'session_open',
          'js',
        ]),
      );

      // An unknown tool name is not an argument problem.
      const unknown = await broker.client.callTool({
        name: 'io_tool_that_does_not_exist',
        arguments: {},
      });
      expect(
        (unknown.structuredContent as { error?: { code?: string } }).error
          ?.code,
      ).toBe('INTERNAL');
    } finally {
      await broker.close();
    }
  }, 60_000);
});

describe('API-02.1 typed recipes and schema completeness', () => {
  it('API-02.1 compiles and runs every documented recipe against the stub', async () => {
    // Compile result: every recipe is a function typed against the bridge.
    expectTypeOf<typeof fileCopyRecipe>()
      .parameter(0)
      .toMatchTypeOf<NodeReplBridge>();
    const log: string[] = [];
    const stub = developmentStub;
    const fixtures = createRecipeFixtures(
      undefined,
      stub.initialSessionHandle(),
    );
    const order: Array<[string, () => Promise<void>]> = [
      ['request-reply', () => requestReplyRecipe(stub.bridge, fixtures)],
      ['file-copy', () => fileCopyRecipe(stub.bridge, fixtures)],
      ['preview-tee', () => previewTeeRecipe(stub.bridge, fixtures)],
      ['terminal', () => terminalRecipe(stub.bridge, fixtures)],
      [
        'retained-accept',
        () => retainedAcceptRecipe(stub.bridge, fixtures, stub),
      ],
      [
        'linear-pipeline',
        () => linearPipelineRecipe(stub.bridge, stub, fixtures),
      ],
      [
        'dropped-lookup',
        () => droppedLookupRecipe(stub.bridge, stub, fixtures),
      ],
      [
        'lost-inventory',
        () => lostInventoryRecipe(stub.bridge, stub, fixtures, stub),
      ],
      [
        'post-reset-artifact',
        () => postResetArtifactRecipe(stub.bridge, stub, fixtures, stub),
      ],
    ];
    for (const [name, run] of order) {
      stub.reset();
      await run();
      log.push(name);
    }
    expect(log).toEqual(order.map(([name]) => name));
  });

  it('API-02.1 includes the named schema surface', () => {
    expectTypeOf<ErrorCode>().toEqualTypeOf<(typeof ERROR_CODES)[number]>();
    expectTypeOf<EndpointRef['kind']>().toEqualTypeOf<
      'stream' | 'file-source' | 'file-sink'
    >();
    expectTypeOf<FileSource['readRetained']>().toBeFunction();
    expectTypeOf<FileSink['close']>().toBeFunction();
    expectTypeOf<DesktopLease['leaseId']>().toEqualTypeOf<string>();
    expectTypeOf<CopySpec>().toHaveProperty('source');
    expectTypeOf<CmdFileSpec>().toHaveProperty('args');
    expectTypeOf<StartRequest>().toHaveProperty('spec');
    expectTypeOf<OperationDescriptor>().toHaveProperty('streams');
    // A handle distinguishes byte-process streams from combined terminal
    // streams, and a duplex connection keeps opposite directions.
    expectTypeOf<
      Extract<OperationStreams, { kind: 'process' }>
    >().toHaveProperty('stdout');
    expectTypeOf<
      Extract<OperationStreams, { kind: 'terminal' }>
    >().toHaveProperty('input');
    expectTypeOf<PipeConnection['readable']>().toMatchTypeOf<StreamRef>();
    expectTypeOf<PipeConnection['writable']>().toMatchTypeOf<StreamRef>();
  });

  it('API-02.1 declares no undeclared bridge reference in a recipe', () => {
    const declared = bridgeMemberNames();
    expect(declared.size).toBeGreaterThan(10);
    const used = new Set<string>();
    for (const source of RECIPE_SOURCES) {
      const text = readText(source);
      for (const match of text.matchAll(
        /\.(io|desktop|process)\.([A-Za-z][A-Za-z0-9_]*)/g,
      ))
        used.add(match[2] as string);
    }
    const undeclared = [...used].filter((name) => !declared.has(name));
    expect(undeclared).toEqual([]);
  });

  it('API-02.1 exercises the retained pipe-listener recipe end to end', async () => {
    const stub = developmentStub;
    stub.reset();
    const fixtures = createRecipeFixtures(
      undefined,
      stub.initialSessionHandle(),
    );
    await retainedAcceptRecipe(stub.bridge, fixtures, stub);

    // Independent post-conditions: accept identity, replayed prefix, endpoint
    // origin without a fabricated operationId, and proved cleanup.
    const listenSpec = {
      requestId: stub.bridge.io.newRequestId(),
      endpoint: { kind: 'local' as const, name: 'api-02-retained' },
      consumerMode: 'retained' as const,
    };
    const listener = await stub.bridge.io.pipe.listen(listenSpec);
    const acceptSpec = Object.freeze({
      requestId: stub.bridge.io.newRequestId(),
      deadlineMs: 30_000,
      consumerMode: 'retained' as const,
    });
    const pending = listener.accept(acceptSpec);
    const client = await stub.bridge.io.pipe.connect({
      requestId: stub.bridge.io.newRequestId(),
      endpoint: listenSpec.endpoint,
    });
    const server = await pending;
    expect(server.readable.direction).toBe('out');
    expect(server.writable.direction).toBe('in');
    const bytes = new TextEncoder().encode('api-02-payload');
    let offset = 0;
    while (offset < bytes.length) {
      const ack = await client.writeBytes({
        writeId: `api-02-${offset}`,
        offset,
        bytes: bytes.subarray(offset),
      });
      offset = ack.nextOffset;
    }
    const first = await server.readRetained({
      cursor: 0,
      maxBytes: bytes.length,
      decoder: 'utf-8',
    });
    const again = await server.readRetained({
      cursor: 0,
      maxBytes: bytes.length,
      decoder: 'utf-8',
    });
    expect(first.data).toBe('api-02-payload');
    expect(again.data).toBe(first.data);
    expect(again.cursor).toBe(first.cursor);
    const replay = await listener.accept(acceptSpec);
    expect(replay.endpoint.endpointId).toBe(server.endpoint.endpointId);
    expect(replay.streamNumber).toBe(server.streamNumber);
    const record = await stub.io_lookup({ requestId: acceptSpec.requestId });
    expect(record.ok).toBe(true);
    if (!record.ok || record.result.lookupKind !== 'endpoint')
      throw new Error('the accepted request did not resolve to an endpoint');
    const capture = record.result.endpoint.capture;
    expect(capture?.origin.kind).toBe('endpoint');
    if (capture?.origin.kind === 'endpoint') {
      expect(capture.origin.endpointId).toBe(server.endpoint.endpointId);
      expect(capture.origin).not.toHaveProperty('operationId');
    }
    await expect(
      server.close({ drainDeadlineMs: 30_000 }),
    ).resolves.toMatchObject({ closed: true, pendingCleanup: [] });
    await expect(
      listener.close({ closeConnections: true, drainDeadlineMs: 30_000 }),
    ).resolves.toMatchObject({ closed: true, pending: [] });
  });
});
