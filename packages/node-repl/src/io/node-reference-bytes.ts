/**
 * Node-owned bytes with native-owned process lifetime. There is no subprocess
 * launch or process authority here: the shared control adapter owns both.
 *
 * The reserve response is normalized by the caller: `transport` stays at the
 * top level of the reservation, `stdio` is nested and omits `stdin` when the
 * reservation has no stdin. `referencePipeNames` accepts that normalized names
 * object, not the raw reserve acknowledgement.
 */
import net from 'node:net';

import { pipeNameWithinBounds, validPipeTail } from './pipe-name-grammar.js';
import type {
  SpawnInput,
  StdinFenceOutcome,
  WriteOutcome,
} from './process-contract.js';
import type { OperationError } from './types.js';

type OutputDirection = 'stdout' | 'stderr';

export interface ReferencePipeNames {
  readonly transport: 'named-pipe';
  readonly stdin: string | null;
  readonly stdout: string;
  readonly stderr: string;
}

/**
 * The worker's ack must name exactly the transport the reservation declared. A
 * reservation with no declared transport accepts nothing: the broker never
 * assumes one on the worker's behalf.
 */
export function namesReferenceTransport(
  declared: string | undefined,
  acked: unknown,
): boolean {
  return typeof declared === 'string' && acked === declared;
}

const PIPE_PREFIX = '\\\\.\\pipe\\';

function failure(
  code: OperationError['code'],
  phase: OperationError['phase'],
  message: string,
  certainty: OperationError['certainty'] = 'proved',
): OperationError {
  return { code, phase, message, certainty, retryable: false };
}

function validPipeName(name: unknown): name is string {
  if (typeof name !== 'string' || !name.startsWith(PIPE_PREFIX)) {
    return false;
  }
  if (!pipeNameWithinBounds(name, PIPE_PREFIX.length)) {
    return false;
  }
  // One canonical segment under the shared grammar every pipe route agrees on.
  return validPipeTail(name.slice(PIPE_PREFIX.length));
}

/** Validated private endpoint names are transport details, never public streams. */
export function referencePipeNames(
  value: unknown,
  wantsStdin: boolean,
): ReferencePipeNames {
  const bad = () =>
    failure(
      'PROTOCOL_VIOLATION',
      'launch',
      'Invalid reference pipe reservation.',
    );
  if (typeof value !== 'object' || value === null) {
    throw bad();
  }
  const fields = value as Record<string, unknown>;
  const stdinField = fields['stdin'];
  const stdinValid = wantsStdin
    ? validPipeName(stdinField)
    : stdinField === undefined || stdinField === null;
  if (
    fields['transport'] !== 'named-pipe' ||
    !validPipeName(fields['stdout']) ||
    !validPipeName(fields['stderr']) ||
    !stdinValid
  ) {
    throw bad();
  }
  const names = [
    fields['stdout'],
    fields['stderr'],
    ...(wantsStdin ? [fields['stdin']] : []),
  ];
  if (new Set(names).size !== names.length) {
    throw bad();
  }
  return {
    transport: 'named-pipe',
    stdin: wantsStdin ? (fields['stdin'] as string) : null,
    stdout: fields['stdout'],
    stderr: fields['stderr'],
  };
}

interface Reader {
  readonly socket: net.Socket;
  readonly buffer: Buffer;
  offset: number;
  busy: boolean;
  eof: boolean;
  closed: boolean;
  ended: boolean;
  stopped: boolean;
}

interface FenceState {
  readonly offset: number;
  readonly completion: Promise<Error | null>;
  applied: boolean;
  failed: boolean;
}

/**
 * A single supplied onread buffer per output. Partial acknowledgements retain
 * the suffix in that same buffer, with the socket paused until it is consumed.
 * Shutdown never settles a borrowed callback on the consumer's behalf.
 */
export class NodeReferenceBytes {
  private readonly readers: Record<OutputDirection, Reader>;
  private readonly sockets = new Set<net.Socket>();
  private readonly closed = new Set<net.Socket>();
  private stdin: net.Socket | null = null;
  private stopped = false;
  private writeBusy = false;
  private writeUncertain = false;
  private written = 0;
  private fence: FenceState | null = null;
  private fenceBusy = false;
  private firstFailure: OperationError | null = null;

  constructor(
    private readonly input: Pick<
      SpawnInput,
      'onOutput' | 'onProducerEnd' | 'onFailure' | 'onInputProgress'
    >,
    readonly bufferBytes: number,
    private readonly nowMs: () => number,
  ) {
    if (
      !Number.isSafeInteger(bufferBytes) ||
      bufferBytes < 1 ||
      bufferBytes > 1_048_576
    ) {
      throw new RangeError(
        'Reference read buffer is outside the supported bound.',
      );
    }
    this.readers = {
      stdout: this.reader('stdout'),
      stderr: this.reader('stderr'),
    };
  }

  private register(socket: net.Socket): net.Socket {
    this.sockets.add(socket);
    socket.on('close', () => this.closed.add(socket));
    // Install before connect so every failed attachment is observed and owned.
    socket.on('error', () =>
      this.fail(
        failure(
          'STREAM_GAP',
          'running',
          'A reference byte endpoint failed.',
          'uncertain',
        ),
      ),
    );
    return socket;
  }

  private reader(direction: OutputDirection): Reader {
    const buffer = Buffer.allocUnsafe(this.bufferBytes);
    const socket = this.register(
      new net.Socket({
        onread: {
          buffer,
          callback: (count, storage) => {
            const reader = this.readers[direction];
            if (count <= 0) {
              return false;
            }
            if (
              reader.busy ||
              storage !== buffer ||
              count > buffer.byteLength
            ) {
              this.fail(
                failure(
                  'PROTOCOL_VIOLATION',
                  'read',
                  'Reference buffer ownership changed.',
                ),
              );
              return false;
            }
            reader.busy = true;
            // The first await is reached before this returns, and false pauses
            // libuv before it can reuse the supplied buffer.
            void this.consume(direction, reader, count);
            return false;
          },
        },
      }),
    );
    const reader: Reader = {
      socket,
      buffer,
      offset: 0,
      busy: false,
      eof: false,
      closed: false,
      ended: false,
      stopped: false,
    };
    socket.on('end', () => {
      reader.eof = true;
      this.end(direction, reader);
    });
    socket.on('close', () => {
      reader.closed = true;
      if (!reader.eof) {
        reader.stopped = true;
      }
      this.end(direction, reader);
    });
    return reader;
  }

  private async consume(
    direction: OutputDirection,
    reader: Reader,
    count: number,
  ): Promise<void> {
    let consumed = 0;
    try {
      while (consumed < count && !this.stopped && !reader.stopped) {
        const remaining = count - consumed;
        const result = await this.input.onOutput(direction, {
          offset: reader.offset,
          bytes: reader.buffer.subarray(consumed, count),
          observation: null,
        });
        if (
          !Number.isSafeInteger(result.acceptedBytes) ||
          result.acceptedBytes < 0 ||
          result.acceptedBytes > remaining ||
          !Number.isSafeInteger(reader.offset + result.acceptedBytes)
        ) {
          this.fail(
            failure(
              'PROTOCOL_VIOLATION',
              'read',
              'Invalid reference output acknowledgement.',
            ),
          );
          break;
        }
        consumed += result.acceptedBytes;
        reader.offset += result.acceptedBytes;
        if (result.error !== null) {
          this.fail(result.error);
          break;
        }
        if (result.acceptedBytes === 0) {
          this.fail(
            failure(
              'STREAM_GAP',
              'read',
              'A non-empty reference output batch made no progress.',
            ),
          );
          break;
        }
      }
    } catch {
      this.fail(
        failure(
          'STREAM_GAP',
          'read',
          'Reference output consumption failed.',
          'uncertain',
        ),
      );
    } finally {
      // Even if cancellation happened during await, its genuine accepted
      // prefix was accounted for before the end is emitted.
      if (consumed !== count) {
        reader.stopped = true;
      }
      reader.busy = false;
      this.end(direction, reader);
      if (!this.stopped && !reader.stopped && !reader.eof && !reader.closed) {
        reader.socket.resume();
      }
    }
  }

  private end(direction: OutputDirection, reader: Reader): void {
    if (reader.busy || reader.ended) {
      return;
    }
    if (this.stopped || reader.stopped) {
      reader.ended = true;
      this.input.onProducerEnd(direction, {
        kind: 'forced-close',
        observedOffset: reader.offset,
        cause: 'stream-reset',
      });
    } else if (reader.eof) {
      reader.ended = true;
      this.input.onProducerEnd(direction, {
        kind: 'eof',
        finalOffset: reader.offset,
      });
    }
  }

  private fail(reason: OperationError): void {
    if (this.firstFailure === null) {
      this.firstFailure = reason;
      this.input.onFailure(reason);
    }
    this.stop();
  }

  async connect(
    names: ReferencePipeNames,
    signal: AbortSignal,
    deadlineMs: number,
  ): Promise<void> {
    if (this.stopped || signal.aborted || this.nowMs() >= deadlineMs) {
      throw failure(
        'DEADLINE_EXPIRED',
        'launch',
        'Reference attachment is no longer live.',
      );
    }
    const abort = () => this.stop();
    signal.addEventListener('abort', abort, { once: true });
    const connect = (socket: net.Socket, name: string) =>
      new Promise<void>((resolve, reject) => {
        let done: (reason?: OperationError) => void = () => undefined;
        const timer = setTimeout(
          () => {
            done(
              failure(
                'DEADLINE_EXPIRED',
                'launch',
                'Reference attachment expired.',
              ),
            );
            this.stop();
          },
          Math.max(1, deadlineMs - this.nowMs()),
        );
        timer.unref();
        done = (reason?: OperationError) => {
          clearTimeout(timer);
          socket.off('connect', connected);
          socket.off('close', ended);
          socket.off('error', failed);
          reason === undefined ? resolve() : reject(reason);
        };
        const connected = () => done();
        const ended = () =>
          done(
            failure(
              'ENDPOINT_CLOSED',
              'launch',
              'Reference attachment closed.',
            ),
          );
        const failed = () =>
          done(
            failure(
              'ENDPOINT_CLOSED',
              'launch',
              'Reference attachment failed.',
            ),
          );
        socket
          .once('connect', connected)
          .once('close', ended)
          .once('error', failed);
        try {
          socket.connect({ path: name });
        } catch (cause) {
          done(
            failure(
              'ENDPOINT_CLOSED',
              'launch',
              cause instanceof Error ? cause.message : String(cause),
            ),
          );
        }
      });
    try {
      const pending = [
        connect(this.readers.stdout.socket, names.stdout),
        connect(this.readers.stderr.socket, names.stderr),
      ];
      if (names.stdin !== null) {
        // Duplex is a transport requirement of the libuv client. A fixed
        // one-byte onread buffer observes the child's EOF without allowing a
        // read queue; any data arriving in this direction is not a product
        // input and fails the operation instead of being buffered.
        this.stdin = this.register(
          new net.Socket({
            onread: {
              buffer: Buffer.allocUnsafe(1),
              callback: (count) => {
                if (count > 0) {
                  this.fail(
                    failure(
                      'STREAM_GAP',
                      'read',
                      'The child produced data on its stdin channel.',
                      'uncertain',
                    ),
                  );
                }
                return false;
              },
            },
          }),
        );
        this.stdin.on('end', () => this.stdin?.destroy());
        pending.push(connect(this.stdin, names.stdin));
      }
      await Promise.all(pending);
      if (this.stopped || signal.aborted) {
        throw failure(
          'SESSION_RESET',
          'launch',
          'Reference attachment revoked.',
        );
      }
    } catch (cause) {
      this.stop();
      throw cause;
    } finally {
      signal.removeEventListener('abort', abort);
    }
  }

  write(
    offset: number,
    bytes: Uint8Array,
    deadlineMs: number,
  ): Promise<WriteOutcome> {
    const rejected = (reason: OperationError): WriteOutcome => ({
      kind: 'rejected',
      acceptedBytes: 0,
      writtenBytes: this.written,
      certainty: reason.certainty ?? 'proved',
      error: reason,
    });
    const socket = this.stdin;
    if (
      this.stopped ||
      socket === null ||
      socket.destroyed ||
      this.fence !== null
    ) {
      return Promise.resolve(
        rejected(
          failure('ENDPOINT_CLOSED', 'write', 'Reference stdin is closed.'),
        ),
      );
    }
    if (this.writeBusy || this.writeUncertain) {
      return Promise.resolve(
        rejected(
          failure(
            'ENDPOINT_BUSY',
            'write',
            'Reference stdin still owns an unsettled write.',
            'uncertain',
          ),
        ),
      );
    }
    if (
      offset !== this.written ||
      !Number.isSafeInteger(offset + bytes.byteLength)
    ) {
      return Promise.resolve(
        rejected(
          failure(
            'STREAM_OFFSET_MISMATCH',
            'write',
            'Reference stdin offset does not match.',
          ),
        ),
      );
    }
    if (this.nowMs() >= deadlineMs) {
      return Promise.resolve(
        rejected(
          failure(
            'DEADLINE_EXPIRED',
            'write',
            'Reference write expired before submission.',
          ),
        ),
      );
    }
    this.writeBusy = true;
    return new Promise((resolve) => {
      let answered = false;
      const reply = (value: WriteOutcome) => {
        if (!answered) {
          answered = true;
          resolve(value);
        }
      };
      const timer = setTimeout(
        () => {
          // The bytes may still reach the pipe. Keep the attempt owned until the
          // socket callback reports its genuine result.
          this.writeUncertain = true;
          reply(
            rejected(
              failure(
                'DEADLINE_EXPIRED',
                'write',
                'Reference write completion is unknown.',
                'uncertain',
              ),
            ),
          );
        },
        Math.max(1, deadlineMs - this.nowMs()),
      );
      timer.unref();
      const settled = (cause?: Error | null) => {
        clearTimeout(timer);
        this.writeBusy = false;
        if (cause) {
          this.writeUncertain = true;
          reply(
            rejected(
              failure(
                'ENDPOINT_CLOSED',
                'write',
                'Reference write failed with an unknown tail.',
                'uncertain',
              ),
            ),
          );
          return;
        }
        // A late completion still publishes the exact native prefix; the
        // uncertain flag prevents any replay on this direction.
        this.written += bytes.byteLength;
        this.input.onInputProgress?.({
          writtenBytes: this.written,
          discardedBytes: 0,
        });
        reply({
          kind: 'accepted',
          acceptedBytes: bytes.byteLength,
          writtenBytes: this.written,
          nextOffset: this.written,
          continued: false,
        });
      };
      try {
        socket.write(bytes, settled);
      } catch {
        settled(new Error('Reference write submission failed.'));
      }
    });
  }

  async closeStdin(
    finalOffset: number,
    deadlineMs: number,
  ): Promise<StdinFenceOutcome> {
    const rejected = (reason: OperationError): StdinFenceOutcome => ({
      kind: 'rejected',
      acceptedBytes: 0,
      certainty: reason.certainty ?? 'proved',
      error: reason,
    });
    if (this.fence !== null && this.fence.offset !== finalOffset) {
      return rejected(
        failure(
          'STREAM_OFFSET_MISMATCH',
          'close',
          'Reference stdin fence changed.',
        ),
      );
    }
    if (this.fence === null) {
      if (this.writeBusy || this.writeUncertain) {
        return rejected(
          failure(
            'ENDPOINT_BUSY',
            'close',
            'Reference stdin write is unsettled.',
            'uncertain',
          ),
        );
      }
      if (finalOffset !== this.written) {
        return rejected(
          failure(
            'STREAM_OFFSET_MISMATCH',
            'close',
            'Reference stdin fence is not at the confirmed prefix.',
          ),
        );
      }
      const socket = this.stdin;
      if (this.stopped || socket === null || socket.destroyed) {
        return rejected(
          failure('ENDPOINT_CLOSED', 'close', 'Reference stdin is closed.'),
        );
      }
      if (this.nowMs() >= deadlineMs) {
        return rejected(
          failure(
            'DEADLINE_EXPIRED',
            'close',
            'Reference stdin close expired.',
          ),
        );
      }
      let settleCompletion: (cause: Error | null) => void = () => undefined;
      const completion = new Promise<Error | null>((resolve) => {
        settleCompletion = resolve;
      });
      const fence: FenceState = {
        offset: finalOffset,
        completion,
        applied: false,
        failed: false,
      };
      this.fence = fence;
      this.fenceBusy = true;
      const done = (cause?: Error | null) => {
        this.fenceBusy = false;
        if (cause) {
          fence.failed = true;
        } else {
          fence.applied = true;
        }
        settleCompletion(cause ?? null);
      };
      try {
        socket.end(done);
      } catch (cause) {
        done(cause instanceof Error ? cause : new Error(String(cause)));
      }
    }
    const fence = this.fence as FenceState;
    if (fence.applied) {
      return { kind: 'accepted', fence: 'applied', finalOffset };
    }
    if (fence.failed) {
      return rejected(
        failure(
          'ENDPOINT_CLOSED',
          'close',
          'Reference stdin close failed.',
          'uncertain',
        ),
      );
    }
    let timeoutTimer: NodeJS.Timeout | undefined;
    const outcome = await Promise.race([
      fence.completion,
      new Promise<'timeout'>((resolve) => {
        timeoutTimer = setTimeout(
          () => resolve('timeout'),
          Math.max(1, deadlineMs - this.nowMs()),
        );
        timeoutTimer.unref();
      }),
    ]).finally(() => {
      // A real completion must not leave a per-call timer observing until a
      // possibly distant deadline.
      if (timeoutTimer !== undefined) {
        clearTimeout(timeoutTimer);
      }
    });
    if (outcome === 'timeout') {
      // The completion stays owned; a later attempt reuses the same end
      // callback result instead of caching this timed-out answer.
      return rejected(
        failure(
          'DEADLINE_EXPIRED',
          'close',
          'Reference stdin close completion is unknown.',
          'uncertain',
        ),
      );
    }
    if (outcome !== null) {
      return rejected(
        failure(
          'ENDPOINT_CLOSED',
          'close',
          'Reference stdin close failed.',
          'uncertain',
        ),
      );
    }
    return { kind: 'accepted', fence: 'applied', finalOffset };
  }

  /** Synchronous intake stop; borrowed buffers remain reachable until settled. */
  stop(): void {
    if (this.stopped) {
      return;
    }
    this.stopped = true;
    for (const socket of this.sockets) {
      socket.destroy();
    }
    for (const direction of ['stdout', 'stderr'] as const) {
      this.end(direction, this.readers[direction]);
    }
  }

  get settled(): boolean {
    return (
      !this.readers.stdout.busy &&
      !this.readers.stderr.busy &&
      !this.writeBusy &&
      !this.fenceBusy &&
      this.closed.size === this.sockets.size
    );
  }

  async release(deadlineMs: number): Promise<boolean> {
    this.stop();
    while (!this.settled && this.nowMs() < deadlineMs) {
      await new Promise((resolve) => setTimeout(resolve, 2));
    }
    return this.settled;
  }
}
