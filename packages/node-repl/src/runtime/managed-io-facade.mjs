/* global Buffer */
/**
 * VM-local public facade. This self-contained factory is compiled in the cell's
 * realm; only JSON strings and request-id strings cross its private host seam.
 */
export function createManagedIoFacade(bridge) {
  const parse = JSON.parse;
  const stringify = JSON.stringify;
  const freeze = Object.freeze;
  const isView = ArrayBuffer.isView;
  const ErrorType = Error;
  const isSafeInteger = Number.isSafeInteger;
  const fromBytes = Buffer.from.bind(Buffer);

  function localError(source) {
    const error = new ErrorType(source?.message || 'Managed I/O failed.');
    error.code = source?.code || 'NATIVE_ERROR';
    return error;
  }
  function sync(method) {
    let envelope;
    try {
      envelope = parse(bridge.managedIoSync(method));
    } catch {
      throw localError({ message: 'Managed I/O host bridge failed.' });
    }
    if (!envelope.ok) throw localError(envelope.error);
    return envelope.result;
  }
  async function call(method, payload) {
    let envelope;
    try {
      envelope = parse(await bridge.managedIoCall(method, stringify(payload)));
    } catch {
      throw localError({ message: 'Managed I/O host bridge failed.' });
    }
    if (!envelope.ok) {
      const error = localError(envelope.error);
      error.detail = envelope.error;
      error.response = envelope.response;
      throw error;
    }
    return envelope.result;
  }
  /**
   * @template {'source' | 'sink'} K
   * @param {unknown} spec
   * @param {K} kind
   * @returns {Promise<K extends 'source' ? import('../io/types.js').FileSource : import('../io/types.js').FileSink>}
   */
  async function fileEndpoint(spec, kind) {
    let endpoint = await call(
      kind === 'source' ? 'fileSource' : 'fileSink',
      spec,
    );
    const ref = { endpointId: endpoint.endpointId };
    while (endpoint.state === 'opening')
      endpoint = await call('endpointStatus', ref);
    if (endpoint.state === 'failed' || endpoint.error)
      throw localError(
        endpoint.error || { message: 'File endpoint open failed.' },
      );
    const stream = endpoint.streams.find(
      (item) => item.direction === (kind === 'source' ? 'out' : 'in'),
    );
    if (!stream)
      throw localError({
        code: 'ENDPOINT_CLOSED',
        message: 'File endpoint closed before it became ready.',
      });
    async function close(options, cancel) {
      const result = await call('endpointClose', {
        ...options,
        ...ref,
        cancel,
      });
      endpoint = await call('endpointStatus', ref);
      if (!result.closed) {
        const error = localError({
          code: 'DEADLINE_EXPIRED',
          message: 'File endpoint cleanup is still pending; retry close.',
        });
        error.detail = result;
        throw error;
      }
      return { committed: result.committed === true, bytes: result.bytes };
    }
    const common = {
      get endpoint() {
        return endpoint;
      },
      path: spec.path,
      stream,
      cancel: async () => {
        await close({}, true);
      },
      close: (options) => close(options || {}, false),
      // The caller-side tag the shared EndpointRef union asks for. The handle
      // names itself, so no caller has to guess which kind it holds.
      ref: () =>
        freeze(
          kind === 'source'
            ? { kind: 'file-source', source: common }
            : { kind: 'file-sink', sink: common },
        ),
    };
    if (kind === 'source') {
      common.consumerMode = endpoint.consumerMode;
      common.readRetained = (options) => {
        if (
          !isSafeInteger(options?.maxBytes) ||
          options.maxBytes <= 0 ||
          options.maxBytes > sync('limits').readMaxBytes
        )
          throw localError({
            code: 'ARGUMENT_INVALID',
            message: 'readRetained.maxBytes must be a bounded positive count.',
          });
        return call('endpointRead', { ...options, ...ref });
      };
      common.close = async () => {
        await close({}, false);
      };
    }
    return freeze(common);
  }
  async function pipeEndpoint(spec, method) {
    let endpoint = await call(method, spec);
    const ref = { endpointId: endpoint.endpointId };
    while (endpoint.state === 'opening')
      endpoint = await call('pipeStatus', ref);
    if (endpoint.state !== 'ready' || endpoint.error) {
      const error = localError(
        endpoint.error || {
          code: 'ENDPOINT_CLOSED',
          message: 'The pipe closed before it became ready.',
        },
      );
      error.endpoint = endpoint;
      throw error;
    }
    if (method === 'pipeListen') {
      const listener = { listenerId: endpoint.listenerId };
      return freeze({
        ...listener,
        ...ref,
        requestId: endpoint.requestId,
        get endpoint() {
          return endpoint;
        },
        consumerMode: endpoint.consumerMode,
        accept: (options) =>
          pipeEndpoint({ ...options, ...listener }, 'pipeAccept'),
        close: async (options = {}) => {
          const result = await call('listenerClose', {
            ...options,
            ...listener,
          });
          endpoint = await call('pipeStatus', ref);
          return result;
        },
      });
    }
    const readable = endpoint.streams.find((item) => item.direction === 'out');
    const writable = endpoint.streams.find((item) => item.direction === 'in');
    if (
      !readable ||
      !writable ||
      readable.streamNumber !== writable.streamNumber
    )
      throw localError({
        code: 'STREAM_UNBOUND',
        message: 'The pipe has no proved duplex binding.',
      });
    function boundedRead(options) {
      if (
        !isSafeInteger(options?.maxBytes) ||
        options.maxBytes <= 0 ||
        options.maxBytes > sync('limits').readMaxBytes
      )
        throw localError({
          code: 'ARGUMENT_INVALID',
          message: 'maxBytes must be a bounded positive count.',
        });
    }
    return freeze({
      streamNumber: readable.streamNumber,
      readable,
      writable,
      get endpoint() {
        return endpoint;
      },
      async readBytes(options) {
        boundedRead(options);
        const result = await call('pipeReadLive', { ...options, ...ref });
        return { bytes: fromBytes(result.data, 'base64'), eof: result.eof };
      },
      readRetained(options) {
        boundedRead(options);
        return call('endpointRead', { ...options, ...ref });
      },
      writeBytes(options) {
        const bytes = options?.bytes;
        if (!isView(bytes))
          throw localError({
            code: 'ARGUMENT_INVALID',
            message: 'writeBytes.bytes must be a byte view.',
          });
        if (bytes.byteLength > sync('limits').writeMaxBytes)
          throw localError({
            code: 'FRAME_TOO_LARGE',
            message: 'writeBytes exceeds its raw byte bound.',
          });
        return call('pipeWrite', {
          ...ref,
          writeId: options.writeId,
          offset: options.offset,
          data: fromBytes(
            bytes.buffer,
            bytes.byteOffset,
            bytes.byteLength,
          ).toString('base64'),
        });
      },
      shutdownWrite: (options) => call('pipeShutdown', { ...options, ...ref }),
      close: async (options = {}) => {
        const result = await call('pipeClose', { ...options, ...ref });
        endpoint = await call('pipeStatus', ref);
        return result;
      },
    });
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
      if (!isSafeInteger(item.stageIndex) || item.stageIndex < 0) continue;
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

  function terminalView(status, fallback) {
    const list = Array.isArray(status && status.streams) ? status.streams : [];
    const input =
      list.find(
        (item) =>
          item.stream &&
          item.stream.kind === 'terminal-input' &&
          item.stream.direction === 'in',
      )?.stream ?? null;
    const output =
      list.find(
        (item) =>
          item.stream &&
          item.stream.kind === 'terminal-output' &&
          item.stream.direction === 'out',
      )?.stream ?? null;
    if (!input || !output) return fallback;
    return { kind: 'terminal', input, output };
  }

  function handle(view, kind = 'process') {
    const ref = { operation: view.operationId };
    let streams = view.streams;
    function refresh(result) {
      const status = result.status || result;
      if (kind === 'pipeline') {
        if (status && typeof status === 'object')
          streams = pipelineView(status);
        return result;
      }
      if (kind === 'terminal') {
        if (status && typeof status === 'object')
          streams = terminalView(status, streams);
        return result;
      }
      if (Array.isArray(status.streams)) {
        const source = status.streams.find(
          (item) => item.stream.direction === 'out',
        )?.stream;
        const sink = status.streams.find(
          (item) => item.stream.direction === 'in',
        )?.stream;
        streams =
          kind === 'copy'
            ? source && sink
              ? { kind: 'copy', source, sink }
              : { kind: 'none' }
            : {
                kind: 'process',
                stdin:
                  status.streams.find(
                    (item) => item.stream.kind === 'process-stdin',
                  )?.stream ?? null,
                stdout:
                  status.streams.find(
                    (item) => item.stream.kind === 'process-stdout',
                  )?.stream ?? null,
                stderr:
                  status.streams.find(
                    (item) => item.stream.kind === 'process-stderr',
                  )?.stream ?? null,
              };
      }
      return result;
    }
    return freeze({
      operationId: view.operationId,
      requestId: view.requestId,
      get streams() {
        return streams;
      },
      status: () => call('status', ref).then(refresh),
      ready: () => call('ready', ref).then(refresh),
      wait: (options = {}) =>
        call('wait', { ...options, ...ref }).then(refresh),
      cancel: (options = {}) => call('cancel', { ...options, ...ref }),
      deadline: freeze({
        extend: (totalMsFromAdmission) =>
          call('extendDeadline', { ...ref, totalMsFromAdmission }),
      }),
      write(options) {
        const bytes = options?.bytes;
        if (!isView(bytes))
          throw localError({
            code: 'ARGUMENT_INVALID',
            message: 'write.bytes must be a byte view.',
          });
        if (bytes.byteLength > sync('limits').writeMaxBytes)
          throw localError({
            code: 'FRAME_TOO_LARGE',
            message: 'write exceeds its raw byte bound.',
          });
        return call('write', {
          ...ref,
          stream: options.stream,
          writeId: options.writeId,
          offset: options.offset,
          data: fromBytes(
            bytes.buffer,
            bytes.byteOffset,
            bytes.byteLength,
          ).toString('base64'),
          encoding: 'base64',
        });
      },
      closeStdin: (options) =>
        call('closeStdin', {
          ...ref,
          stream: options.stream,
          finalOffset: options.finalOffset,
        }),
      readRetained(options) {
        if (!isSafeInteger(options?.maxBytes) || options.maxBytes <= 0)
          throw localError({
            code: 'ARGUMENT_INVALID',
            message: 'readRetained.maxBytes must be a positive exact count.',
          });
        if (options.maxBytes > sync('limits').readMaxBytes)
          throw localError({
            code: 'ARGUMENT_INVALID',
            message: 'readRetained.maxBytes must be a bounded positive count.',
          });
        return call('readRetained', { ...options, ...ref });
      },
      artifacts: () => call('artifacts', ref),
      resize: async (spec) => {
        const cols = spec?.cols;
        const rows = spec?.rows;
        if (
          !isSafeInteger(cols) ||
          !isSafeInteger(rows) ||
          cols < 1 ||
          cols > 1000 ||
          rows < 1 ||
          rows > 1000
        )
          throw localError({
            code: 'ARGUMENT_INVALID',
            message:
              'resize.cols and resize.rows must be exact integers from 1 through 1000.',
          });
        return call('resize', { ...ref, cols, rows });
      },
    });
  }
  return freeze({
    newRequestId: () => sync('newRequestId'),
    // The lone-stream variant of EndpointRef; every other kind names itself.
    endpointRef: (stream) => freeze({ kind: 'stream', stream }),
    spawn: async (spec) => {
      const view = await call('spawn', spec);
      return handle(
        view,
        spec?.mode === 'terminal' || view?.streams?.kind === 'terminal'
          ? 'terminal'
          : 'process',
      );
    },
    pipeline: async (spec) => handle(await call('pipeline', spec), 'pipeline'),
    shell: async (spec) => handle(await call('shell', spec)),
    cmdFile: async (spec) => handle(await call('cmdFile', spec)),
    copy: async (spec) => handle(await call('copy', spec), 'copy'),
    pipe: freeze({
      listen: (spec) => pipeEndpoint(spec, 'pipeListen'),
      connect: (spec) => pipeEndpoint(spec, 'pipeConnect'),
    }),
    file: freeze({
      source: (spec) => fileEndpoint(spec, 'source'),
      sink: (spec) => fileEndpoint(spec, 'sink'),
    }),
  });
}
