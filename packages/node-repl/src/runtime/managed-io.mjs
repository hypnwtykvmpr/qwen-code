/* global Buffer, AbortController */
/**
 * @license
 * SPDX-License-Identifier: Apache-2.0
 */

/**
 * Kernel-side managed-I/O facade.
 *
 * Each cell gets one bridge bound to its exec id, the host retry-timestamp seed
 * and the host-supplied limits. Calls are ephemeral `callId`s on the wire; a
 * caller's durable `spec.requestId` is never reminted here.
 */

function boundError(code, message) {
  const error = new Error(message);
  error.code = code;
  return error;
}

function capability(message) {
  return boundError('CAPABILITY_UNAVAILABLE', message);
}

function base64(bytes) {
  if (bytes instanceof Uint8Array) {
    return Buffer.from(bytes).toString('base64');
  }
  if (ArrayBuffer.isView(bytes)) {
    return Buffer.from(
      bytes.buffer,
      bytes.byteOffset,
      bytes.byteLength,
    ).toString('base64');
  }
  throw boundError('ARGUMENT_INVALID', 'write.bytes must be a byte view');
}

function encoded(value) {
  return Buffer.byteLength(JSON.stringify(value ?? null), 'utf8');
}

/** The bridge of the currently executing cell. Handle methods resolve through
 * this at invocation so a session-lifetime handle survives into later cells. */
let currentManagedIo = null;

export function setCurrentManagedIo(managedIo) {
  currentManagedIo = managedIo;
}

function invokeCurrent(method, payload) {
  if (!currentManagedIo) {
    throw capability('no managed-I/O cell is currently executing');
  }
  return currentManagedIo.call(method, payload);
}

/**
 * @param {{
 *   sendFrame: (frame: object) => void,
 *   execId: string,
 *   retryTimestamp: number,
 *   mintRequestId?: (seed: number) => string,
 *   limits: { requestMaxBytes: number, replyMaxBytes: number, writeMaxBytes: number, readMaxBytes: number, pendingMax: number },
 *   signal: AbortSignal,
 * }} options
 */
export function createManagedIo({
  sendFrame,
  execId,
  retryTimestamp,
  mintRequestId,
  limits,
  signal,
}) {
  /** @type {Map<string, {resolve: Function, reject: Function, controller: AbortController, onAbort: Function}>} */
  const pending = new Map();
  let sequence = 0;
  let closed = false;
  let aggregate = 0;

  function failAll(reason) {
    for (const entry of pending.values()) {
      signal.removeEventListener('abort', entry.onAbort);
      entry.reject(reason);
    }
    pending.clear();
    aggregate = 0;
  }

  function callRaw(method, payload) {
    if (closed || signal.aborted) {
      throw capability(
        'this cell has settled; managed I/O is no longer addressable',
      );
    }
    if (pending.size >= limits.pendingMax) {
      throw boundError(
        'CAPACITY_EXCEEDED',
        'too many pending managed-I/O calls',
      );
    }
    sequence += 1;
    const callId = `${execId}:${sequence}`;
    const frame = { type: 'ioRequest', execId, callId, method, payload };
    const bytes = encoded(frame);
    if (bytes > limits.requestMaxBytes) {
      throw boundError(
        'FRAME_TOO_LARGE',
        'managed-I/O request exceeds its bound',
      );
    }
    if (aggregate + bytes > limits.requestMaxBytes * limits.pendingMax) {
      throw boundError(
        'CAPACITY_EXCEEDED',
        'pending managed-I/O bytes exceed their bound',
      );
    }
    return new Promise((resolve, reject) => {
      const controller = new AbortController();
      const onAbort = () => {
        const entry = pending.get(callId);
        if (!entry) return;
        pending.delete(callId);
        aggregate -= bytes;
        controller.abort();
        reject(capability('the cell was cancelled'));
      };
      signal.addEventListener('abort', onAbort, { once: true });
      pending.set(callId, { resolve, reject, controller, onAbort, bytes });
      aggregate += bytes;
      try {
        sendFrame(frame);
      } catch (error) {
        pending.delete(callId);
        aggregate -= bytes;
        signal.removeEventListener('abort', onAbort);
        reject(
          boundError(
            'NATIVE_ERROR',
            error instanceof Error ? error.message : String(error),
          ),
        );
      }
    });
  }

  function call(method, payload, kind) {
    return callRaw(method, payload).then((result) =>
      unwrap(result, method, kind),
    );
  }

  function unwrap(result, method, kind) {
    if (result && result.ok === true) {
      return method === 'spawn' ||
        method === 'shell' ||
        method === 'cmdFile' ||
        method === 'pipeline'
        ? operationHandle(
            result.result,
            kind ||
              (method === 'pipeline'
                ? 'pipeline'
                : result.result?.streams?.kind === 'terminal'
                  ? 'terminal'
                  : 'process'),
          )
        : result.result;
    }
    const source = result && typeof result === 'object' ? result.error : null;
    const error = boundError(
      (source && source.code) || 'NATIVE_ERROR',
      (source && source.message) || 'managed-I/O call failed',
    );
    if (result && typeof result === 'object' && result.response !== undefined) {
      error.response = result.response;
    }
    if (source && typeof source === 'object') {
      error.detail = source;
    }
    throw error;
  }

  /** Rebuild the pipeline view from one status projection. */
  function pipelineView(status) {
    const list = Array.isArray(status && status.streams) ? status.streams : [];
    const stdin =
      (list.find((item) => item.stream && item.stream.direction === 'in') || {})
        .stream || null;
    const stdout =
      (
        list.find(
          (item) =>
            item.stream &&
            item.stream.direction === 'out' &&
            item.stream.kind === 'process-stdout',
        ) || {}
      ).stream || null;
    const stderr = [];
    for (const item of list) {
      if (
        !item.stream ||
        item.stream.direction !== 'out' ||
        item.stream.kind !== 'process-stderr'
      )
        continue;
      // Explicit stage identity only; never guess an index.
      if (!Number.isSafeInteger(item.stageIndex) || item.stageIndex < 0)
        continue;
      stderr.push({ stageIndex: item.stageIndex, stream: item.stream });
    }
    stderr.sort((left, right) => left.stageIndex - right.stageIndex);
    return {
      kind: 'pipeline',
      stdin,
      stdout,
      stderr,
      stages: Array.isArray(status && status.stages)
        ? status.stages.slice()
        : [],
    };
  }

  /**
   * Rebuild the explicit terminal pair from a status projection. A missing pair
   * keeps the previous terminal view; it is never replaced by process/null.
   */
  function terminalView(status, fallback) {
    const list = Array.isArray(status && status.streams) ? status.streams : [];
    const input =
      (
        list.find(
          (item) =>
            item.stream &&
            item.stream.kind === 'terminal-input' &&
            item.stream.direction === 'in',
        ) || {}
      ).stream || null;
    const output =
      (
        list.find(
          (item) =>
            item.stream &&
            item.stream.kind === 'terminal-output' &&
            item.stream.direction === 'out',
        ) || {}
      ).stream || null;
    if (!input || !output) return fallback;
    return { kind: 'terminal', input, output };
  }

  function operationHandle(view, kind = 'process') {
    if (
      !view ||
      typeof view.operationId !== 'string' ||
      typeof view.requestId !== 'string' ||
      typeof view.streams !== 'object'
    ) {
      throw boundError(
        'NATIVE_ERROR',
        'spawn did not return an operation view',
      );
    }
    const ref = { operation: view.operationId };
    let latestStreams = view.streams ?? null;
    const pipelineHandle = kind === 'pipeline';
    const terminalHandle = kind === 'terminal';
    const refresh = (result) => {
      if (pipelineHandle) {
        const status =
          result && typeof result === 'object'
            ? (result.status ?? result)
            : null;
        if (status && typeof status === 'object')
          latestStreams = pipelineView(status);
        return result;
      }
      if (terminalHandle) {
        const status =
          result && typeof result === 'object'
            ? (result.status ?? result)
            : null;
        if (status && typeof status === 'object')
          latestStreams = terminalView(status, latestStreams);
        return result;
      }
      const next =
        result && typeof result === 'object'
          ? (result.streams ?? result.status?.streams)
          : null;
      if (next && typeof next === 'object') latestStreams = next;
      return result;
    };
    const handle = {
      operationId: view.operationId,
      requestId: view.requestId,
      get streams() {
        return latestStreams;
      },
      status: () => invokeCurrent('status', ref).then(refresh),
      wait: (spec = {}) =>
        invokeCurrent('wait', { ...ref, ...spec }).then(refresh),
      ready: () => invokeCurrent('ready', ref).then(refresh),
      cancel: (options = {}) => invokeCurrent('cancel', { ...ref, ...options }),
      deadline: {
        extend: (totalMsFromAdmission) =>
          invokeCurrent('extendDeadline', { ...ref, totalMsFromAdmission }),
      },
      write: (spec) => {
        const raw = spec && spec.bytes;
        const rawBytes =
          raw instanceof Uint8Array
            ? raw.byteLength
            : ArrayBuffer.isView(raw)
              ? raw.byteLength
              : NaN;
        if (!Number.isSafeInteger(rawBytes) || rawBytes < 0) {
          throw boundError(
            'ARGUMENT_INVALID',
            'write.bytes must be a byte view',
          );
        }
        if (rawBytes > limits.writeMaxBytes) {
          throw boundError(
            'FRAME_TOO_LARGE',
            'write payload exceeds its raw byte bound',
          );
        }
        const data = base64(raw);
        const rest = { ...spec };
        delete rest.bytes;
        return invokeCurrent('write', {
          ...ref,
          ...rest,
          data,
          encoding: 'base64',
        });
      },
      closeStdin: (spec) =>
        invokeCurrent('closeStdin', {
          ...ref,
          stream: spec.stream,
          finalOffset: spec.finalOffset,
        }),
      readRetained: (spec) => {
        const maxBytes = Number(spec && spec.maxBytes);
        if (!Number.isSafeInteger(maxBytes) || maxBytes <= 0) {
          throw boundError(
            'ARGUMENT_INVALID',
            'readRetained.maxBytes is invalid',
          );
        }
        if (maxBytes > limits.readMaxBytes) {
          throw boundError(
            'FRAME_TOO_LARGE',
            'readRetained.maxBytes exceeds its bound',
          );
        }
        return invokeCurrent('readRetained', { ...ref, ...spec, maxBytes });
      },
      artifacts: () => invokeCurrent('artifacts', ref),
      resize: async (spec) => {
        const cols = Number(spec && spec.cols);
        const rows = Number(spec && spec.rows);
        if (
          !Number.isSafeInteger(cols) ||
          !Number.isSafeInteger(rows) ||
          cols < 1 ||
          cols > 1000 ||
          rows < 1 ||
          rows > 1000
        ) {
          throw boundError(
            'ARGUMENT_INVALID',
            'resize.cols and resize.rows must be exact integers from 1 through 1000',
          );
        }
        return invokeCurrent('resize', { ...ref, cols, rows });
      },
    };
    return Object.freeze(handle);
  }

  const bridge = Object.freeze({
    newRequestId() {
      if (closed) {
        throw capability('this cell has settled');
      }
      if (typeof mintRequestId !== 'function') {
        throw capability(
          'the host supplied no request-id minter for this cell',
        );
      }
      return mintRequestId(retryTimestamp);
    },
    spawn: async (spec) =>
      call(
        'spawn',
        spec,
        spec && spec.mode === 'terminal' ? 'terminal' : 'process',
      ),
    pipeline: async (spec) => call('pipeline', spec),
    shell: async (spec) => call('shell', spec),
    cmdFile: async (spec) => call('cmdFile', spec),
    copy: async () => {
      throw capability('copy operations are not implemented by this bridge');
    },
    pipe: Object.freeze({
      listen: async () => {
        throw capability('pipe endpoints are not implemented by this bridge');
      },
      connect: async () => {
        throw capability('pipe endpoints are not implemented by this bridge');
      },
    }),
    file: Object.freeze({
      source: async () => {
        throw capability('file endpoints are not implemented by this bridge');
      },
      sink: async () => {
        throw capability('file endpoints are not implemented by this bridge');
      },
    }),
  });

  function handleResult(message) {
    if (!message || message.execId !== execId) return;
    const entry = pending.get(message.callId);
    if (!entry) return; // late reply after settle: dropped
    pending.delete(message.callId);
    aggregate -= entry.bytes ?? 0;
    signal.removeEventListener('abort', entry.onAbort);
    entry.resolve(message.result);
  }

  function settle() {
    if (closed) return;
    closed = true;
    failAll(capability('the cell settled before this call completed'));
  }

  return {
    bridge,
    handleResult,
    settle,
    call,
    callRaw,
    pendingCount: () => pending.size,
  };
}

/** Facade used when managed I/O was not negotiated for this kernel. */
export const unavailableManagedIo = Object.freeze({
  newRequestId() {
    throw capability('managed I/O is not enabled for this session');
  },
  spawn: async () => {
    throw capability('managed I/O is not enabled for this session');
  },
  pipeline: async () => {
    throw capability('managed I/O is not enabled for this session');
  },
  shell: async () => {
    throw capability('managed I/O is not enabled for this session');
  },
  cmdFile: async () => {
    throw capability('managed I/O is not enabled for this session');
  },
  copy: async () => {
    throw capability('managed I/O is not enabled for this session');
  },
  pipe: Object.freeze({
    listen: async () => {
      throw capability('managed I/O is not enabled for this session');
    },
    connect: async () => {
      throw capability('managed I/O is not enabled for this session');
    },
  }),
  file: Object.freeze({
    source: async () => {
      throw capability('managed I/O is not enabled for this session');
    },
    sink: async () => {
      throw capability('managed I/O is not enabled for this session');
    },
  }),
});
