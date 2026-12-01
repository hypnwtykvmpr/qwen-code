import type {
  Transport,
  TransportSendOptions,
} from '@modelcontextprotocol/sdk/shared/transport.js';
import type {
  JSONRPCMessage,
  MessageExtraInfo,
} from '@modelcontextprotocol/sdk/types.js';
import { responseMetadata } from './response.js';
import { RESPONSE_CLOCK_MARKER, responseClockBlock } from './mcp-response.js';
import type { ResponseMetadata, ToolResult } from './types.js';
import type { DiagnosticErrorFact, DiagnosticOwnerTag } from './diagnostics.js';

type ObjectValue = Record<string, unknown>;
function object(value: unknown): value is ObjectValue {
  return value !== null && typeof value === 'object' && !Array.isArray(value);
}

/** In-flight owner contexts are bounded; an evicted owner is lost attribution. */
export const MAX_DISPATCH_CONTEXTS = 64;

export interface ResponseClockObserver {
  /**
   * Pure root-supplied selector over the raw `tools/call` request. It reports
   * the owner named by the handle's syntactic host/broker identity and keeps
   * the supplied generation: no session-registry read, no current-generation
   * rewrite. A foreign, cross-broker or malformed handle returns null. The
   * observer never sees the raw arguments.
   */
  readonly selectOwner?: (request: JSONRPCMessage) => DiagnosticOwnerTag | null;
  /** Diagnostic-only sink; it never alters the forwarded response. */
  readonly onBoundary?: (fact: DiagnosticErrorFact) => void;
  /**
   * Re-validate a rejected call against the tool's own zod input schema and
   * report the first issue. Returns null when the call is valid or the tool is
   * unknown; an unknown tool is not an argument problem.
   */
  readonly validateInput?: (
    tool: string,
    args: ObjectValue,
  ) => { readonly dimension: string | null; readonly message: string } | null;
}

function scalarOwner(value: unknown): DiagnosticOwnerTag | null {
  if (!object(value)) return null;
  const sessionId = value['sessionId'];
  const generation = value['generation'];
  if (
    typeof sessionId !== 'string' ||
    sessionId.length === 0 ||
    sessionId.length > 128 ||
    !Number.isSafeInteger(generation) ||
    (generation as number) < 0
  )
    return null;
  return { sessionId, generation: generation as number };
}

/** Add emission metadata without altering requests, notifications or payloads. */
export function stampReply(message: JSONRPCMessage): JSONRPCMessage {
  if (!('id' in message) || 'method' in message) return message;
  const response = responseMetadata();
  if ('error' in message) {
    const original = message.error.data;
    const data = object(original)
      ? { ...original }
      : original === undefined
        ? {}
        : { detail: original };
    return {
      ...message,
      error: { ...message.error, data: { ...data, response } },
    };
  }
  if (!('result' in message)) return message;
  const result = { ...message.result };
  if (
    result['isError'] === true &&
    !object(result['structuredContent']) &&
    Array.isArray(result['content'])
  ) {
    // The SDK catches validation/handler errors and discards their error codes.
    // Preserve its message and uncertainty rather than infer a code from prose.
    const text = result['content']
      .flatMap((block: unknown) =>
        object(block) &&
        block['type'] === 'text' &&
        typeof block['text'] === 'string'
          ? [block['text']]
          : [],
      )
      .join('\n');
    const envelope: ToolResult<never> = {
      ok: false,
      response,
      error: {
        code: 'INTERNAL',
        phase: 'admission',
        message: text || 'The MCP tool failed.',
        retryable: false,
        certainty: 'uncertain',
      },
    };
    result['structuredContent'] = envelope;
  }
  const structured = result['structuredContent'];
  let metadata: ResponseMetadata = response;
  if (
    object(structured) &&
    typeof structured['ok'] === 'boolean' &&
    object(structured['response'])
  ) {
    // Session context is an already consistent snapshot. Do not touch activity,
    // relabel cached results, or resolve artifacts through a live session here.
    metadata = {
      ...response,
      session: (structured['response']['session'] ??
        null) as ResponseMetadata['session'],
    };
    let payload = structured['result'];
    if (
      structured['ok'] === true &&
      object(payload) &&
      'retryTimestamp' in payload &&
      'capabilities' in payload &&
      'serverTime' in payload
    ) {
      payload = { ...payload, serverTime: response.serverTime };
    }
    result['structuredContent'] = {
      ...structured,
      response: metadata,
      ...(structured['ok'] === true ? { result: payload } : {}),
    };
  }
  result['_meta'] = {
    ...(object(result['_meta']) ? result['_meta'] : {}),
    response: metadata,
  };
  if (Array.isArray(result['content'])) {
    let replaced = false;
    const content = result['content'].map((block: unknown) => {
      if (
        object(block) &&
        object(block['_meta']) &&
        block['_meta'][RESPONSE_CLOCK_MARKER] === true
      ) {
        replaced = true;
        return responseClockBlock(metadata);
      }
      return block;
    });
    if (!replaced) content.push(responseClockBlock(metadata));
    result['content'] = content;
  }
  return { ...message, result };
}

/** The SDK owns this wrapper; it in turn owns the supplied transport. */
export class ResponseClockTransport implements Transport {
  onclose?: () => void;
  onerror?: (error: Error) => void;
  onmessage?: <T extends JSONRPCMessage>(
    message: T,
    extra?: MessageExtraInfo,
  ) => void;
  private readonly owners = new Map<
    number | string,
    DiagnosticOwnerTag | null
  >();
  private observed = new WeakSet<object>();
  /**
   * Pending call arguments, kept only until the reply arrives so a schema
   * rejection can be re-validated structurally. Bounded, never logged, never
   * written to a record, and dropped on reply or eviction.
   */
  private readonly calls = new Map<
    number | string,
    { readonly tool: string; readonly args: ObjectValue }
  >();

  constructor(
    private readonly inner: Transport,
    private readonly observer: ResponseClockObserver = {},
  ) {}

  get sessionId(): string | undefined {
    return this.inner.sessionId;
  }
  set sessionId(value: string | undefined) {
    this.inner.sessionId = value;
  }

  setProtocolVersion(version: string): void {
    this.inner.setProtocolVersion?.(version);
  }

  async start(): Promise<void> {
    this.inner.onclose = () => this.onclose?.();
    this.inner.onerror = (error) => this.onerror?.(error);
    this.inner.onmessage = (message, extra) => {
      this.rememberOwner(message);
      this.rememberCall(message);
      this.onmessage?.(message, extra);
    };
    await this.inner.start();
  }

  /** Retain one pending tool call until its reply is classified. */
  private rememberCall(message: JSONRPCMessage): void {
    if (
      this.observer.validateInput === undefined ||
      !('method' in message) ||
      message.method !== 'tools/call' ||
      !('id' in message)
    )
      return;
    const id = message.id as unknown;
    if (typeof id !== 'number' && typeof id !== 'string') return;
    const params = message.params as unknown;
    if (!object(params)) return;
    const tool = params['name'];
    const args = params['arguments'];
    if (typeof tool !== 'string') return;
    if (this.calls.size >= MAX_DISPATCH_CONTEXTS) {
      const oldest = this.calls.keys().next().value;
      if (oldest !== undefined) this.calls.delete(oldest);
    }
    this.calls.set(id, { tool, args: object(args) ? args : {} });
  }

  /**
   * The SDK discards its InvalidParams code and returns a bare text error. For
   * a pending call whose arguments fail the tool's own zod schema, that
   * rejection is an argument error by construction, so it becomes a structured
   * ARGUMENT_INVALID envelope. Every other shape keeps its existing handling.
   */
  private classifyFailure(message: JSONRPCMessage): {
    readonly message: JSONRPCMessage;
    readonly converted: {
      readonly code: 'ARGUMENT_INVALID';
      readonly phase: 'admission';
      readonly certainty: 'proved';
    } | null;
  } {
    const passthrough = { message, converted: null };
    if (
      this.observer.validateInput === undefined ||
      !('id' in message) ||
      'method' in message ||
      !('result' in message)
    )
      return passthrough;
    const id = message.id as unknown;
    if (typeof id !== 'number' && typeof id !== 'string') return passthrough;
    const call = this.calls.get(id);
    this.calls.delete(id);
    if (call === undefined) return passthrough;
    const result = message.result;
    if (
      !object(result) ||
      result['isError'] !== true ||
      object(result['structuredContent']) ||
      !Array.isArray(result['content'])
    )
      return passthrough;
    const issue = this.observer.validateInput(call.tool, call.args);
    if (issue === null) return passthrough;
    const text = result['content'].flatMap((block: unknown) =>
      object(block) &&
      block['type'] === 'text' &&
      typeof block['text'] === 'string'
        ? [block['text']]
        : [],
    );
    const envelope: ToolResult<never> = {
      ok: false,
      response: responseMetadata(),
      error: {
        code: 'ARGUMENT_INVALID',
        phase: 'admission',
        message: issue.message,
        retryable: false,
        certainty: 'proved',
        ...(issue.dimension === null ? {} : { dimension: issue.dimension }),
      },
    };
    return {
      message: {
        ...message,
        result: {
          ...result,
          structuredContent: envelope,
          content:
            text.length === 0
              ? result['content']
              : [{ type: 'text', text: text.join('\n') }],
        },
      },
      converted: {
        code: 'ARGUMENT_INVALID',
        phase: 'admission',
        certainty: 'proved',
      },
    };
  }

  /**
   * Remember only the root selector's scalar owner for a tool call. Raw
   * arguments and tool names are never retained; a selector failure is an
   * attribution loss, not a request failure.
   */
  private rememberOwner(message: JSONRPCMessage): void {
    if (
      this.observer.selectOwner === undefined ||
      this.observer.onBoundary === undefined ||
      !('method' in message) ||
      message.method !== 'tools/call' ||
      !('id' in message)
    )
      return;
    const id = message.id as unknown;
    if (typeof id !== 'number' && typeof id !== 'string') return;
    let owner: DiagnosticOwnerTag | null = null;
    try {
      owner = scalarOwner(this.observer.selectOwner(message));
    } catch {
      owner = null;
    }
    if (!this.owners.has(id) && this.owners.size >= MAX_DISPATCH_CONTEXTS) {
      const oldest = this.owners.keys().next().value;
      if (oldest !== undefined) this.owners.delete(oldest);
    }
    this.owners.set(id, owner);
  }

  /**
   * Observe the raw SDK text-only failure shape once. Structured handler
   * results (including retained `ok:false`) are silent; JSON-RPC protocol
   * errors are not reclassified. An evicted owner emits an unscoped occurrence.
   */
  private observeBoundary(
    message: JSONRPCMessage,
    converted: {
      readonly code: 'ARGUMENT_INVALID';
      readonly phase: 'admission';
      readonly certainty: 'proved';
    } | null,
  ): void {
    if (this.observer.onBoundary === undefined || !('id' in message)) return;
    const id = message.id as unknown;
    if (typeof id !== 'number' && typeof id !== 'string') return;
    // Only replies consume dispatch context. A server-originated request also
    // carries an id and must not steal an in-flight call's attribution.
    if ('method' in message) return;
    const owner = this.owners.get(id) ?? null;
    this.owners.delete(id);
    if (!('result' in message)) return;
    const result = message.result;
    if (!object(result) || result['isError'] !== true) return;
    if (!Array.isArray(result['content'])) return;
    if (object(result['structuredContent'])) {
      // Native structured handler results stay silent. A reply the transport
      // itself converted is observed once, from its classified structured
      // error, so diagnostics and the client reply never disagree.
      if (converted === null) return;
      const classifiedFact: DiagnosticErrorFact = {
        code: converted.code,
        phase: converted.phase,
        at: new Date().toISOString(),
        certainty: converted.certainty,
        ...(owner === null ? {} : { owner }),
      };
      try {
        this.observer.onBoundary(classifiedFact);
      } catch {
        // An observer cannot change transport forwarding.
      }
      return;
    }
    const fact: DiagnosticErrorFact = {
      code: 'INTERNAL',
      phase: 'admission',
      at: new Date().toISOString(),
      certainty: 'uncertain',
      ...(owner === null ? {} : { owner }),
    };
    try {
      this.observer.onBoundary(fact);
    } catch {
      // An observer cannot change transport forwarding.
    }
  }

  send(message: JSONRPCMessage, options?: TransportSendOptions): Promise<void> {
    let outbound = message;
    if (typeof message === 'object' && message !== null) {
      const classification = this.classifyFailure(message);
      outbound = classification.message;
      if (!this.observed.has(message)) {
        this.observed.add(message);
        this.observeBoundary(outbound, classification.converted);
      }
    }
    return this.inner.send(stampReply(outbound), options);
  }

  close(): Promise<void> {
    this.owners.clear();
    this.observed = new WeakSet<object>();
    return this.inner.close();
  }
}
