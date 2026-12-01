import { loadOwnershipBootstrap } from './native-ownership.js';
import {
  createNativeProcessBackend,
  productWorkerEligible,
  type ControlQueueBudget,
  type NativeTimingSink,
} from './native-process-backend.js';
import { createNodeReferenceBackend } from './node-reference-backend.js';
import { ProcessBackendRouter } from './process-backend-router.js';
import type { BackendDescriptor, CleanupScope } from './types.js';
import type { BackendCapabilities } from './process-contract.js';
import {
  observeNativeOwner,
  type NativeOwnerDiagnosticProvider,
} from './native-diagnostics.js';

export interface NativeExecution {
  readonly backend: ProcessBackendRouter | null;
  readonly descriptor: BackendDescriptor['native'];
  readonly detail: string;
  /**
   * Exact class of a missing backend: a host that ships no usable artifact is
   * BACKEND_UNAVAILABLE, while a declared worker version or protocol that this
   * broker cannot speak is BACKEND_VERSION_MISMATCH. Null while connected.
   */
  readonly unavailable?: {
    readonly code: 'BACKEND_UNAVAILABLE' | 'BACKEND_VERSION_MISMATCH';
    readonly message: string;
  } | null;
  readonly endpointIdentityAvailable: boolean;
  readonly nativePipesAvailable: boolean;
  /** The manifest provisions the one-way named-pipe adapter for this worker. */
  readonly oneWayPipesAvailable: boolean;
}

/** Resolve shipped artifacts once; this never compiles, downloads or launches. */
export function createNativeExecution(options: {
  readonly maxWorkers: number;
  readonly root?: string;
  readonly bytePath?: 'rust' | 'node-reference';
  /** Optional native stage-timing observer for the backends this creates. */
  readonly diagnostics?: NativeTimingSink;
  /** The configured control-queue bound (limits.control) for every backend. */
  readonly control?: ControlQueueBudget;
  /** Development-only frame trace (data/EOF decisions) for every backend. */
  readonly trace?: (event: Record<string, unknown>) => void;
}): NativeExecution {
  const loaded = loadOwnershipBootstrap(
    options.root === undefined ? {} : { root: options.root },
  );
  const referenceUnavailable =
    loaded.available &&
    options.bytePath === 'node-reference' &&
    !loaded.bootstrap.manifest.worker.bytePaths?.includes('node-reference');
  if (
    !loaded.available ||
    !productWorkerEligible(loaded.bootstrap.manifest) ||
    referenceUnavailable
  ) {
    return {
      backend: null,
      endpointIdentityAvailable: false,
      nativePipesAvailable: false,
      oneWayPipesAvailable: false,
      descriptor: {
        kind: 'node-reference',
        version: 'none',
        workerIncarnation: null,
        cleanupScope: null,
      },
      detail: loaded.available
        ? referenceUnavailable
          ? 'The provisioned worker has no Node reference transport.'
          : 'The provisioned worker is a development fixture.'
        : `${loaded.reason}${loaded.detail ? `: ${loaded.detail}` : ''}`,
      unavailable: loaded.available
        ? null
        : {
            code:
              loaded.reason === 'protocol-mismatch' ||
              loaded.reason === 'binding-mismatch'
                ? 'BACKEND_VERSION_MISMATCH'
                : 'BACKEND_UNAVAILABLE',
            message: `${loaded.reason}${loaded.detail ? `: ${loaded.detail}` : ''}`,
          },
    };
  }
  const bootstrap = loaded.bootstrap;
  const reference = options.bytePath === 'node-reference';
  // A Job exists only on Windows. A Unix worker can prove at most a process
  // group, so neither the capability nor the descriptor claims one. A Unix
  // bundle is reachable only from the explicit development root.
  const ownershipScope: CleanupScope =
    bootstrap.manifest.target === 'win32' ? 'job' : 'process-group';
  const nativePipesAvailable =
    !reference && bootstrap.manifest.worker.nativePipes === true;
  // The manifest provisions the one-way adapter; an adopted hello may narrow it.
  const oneWayPipesAvailable =
    nativePipesAvailable && bootstrap.manifest.worker.oneWayPipes === true;
  const sinkOption = {
    ...(options.diagnostics === undefined
      ? {}
      : { diagnostics: options.diagnostics }),
    ...(options.control === undefined ? {} : { control: options.control }),
    ...(options.trace === undefined ? {} : { trace: options.trace }),
  };
  const capabilities: BackendCapabilities = {
    byteSpawn: true,
    rawCommandLine: bootstrap.manifest.worker.rawCommandLine === true,
    ...(!reference && bootstrap.manifest.worker.terminalProtocol === 1
      ? { terminalProtocol: 1 as const }
      : {}),
    pipeline: !reference && bootstrap.manifest.worker.pipeline === true,
    ...(!reference &&
    bootstrap.manifest.worker.pipeline === true &&
    bootstrap.manifest.worker.pipelineStageDeadlines === 1
      ? { pipelineStageDeadlines: 1 as const }
      : {}),
    ...(!reference &&
    bootstrap.manifest.worker.pipeline === true &&
    bootstrap.manifest.worker.pipelineConsumerRelay === 1
      ? { pipelineConsumerRelay: 1 as const }
      : {}),
    ownership: ownershipScope,
    clock: { kind: 'monotonic', suspendAware: true },
    deadlineEnforcedNatively: true,
    detail:
      (bootstrap.qualification === 'development-unqualified'
        ? `Native backend development-unqualified: the ${bootstrap.manifest.target}-${bootstrap.manifest.arch} bundle is not release-qualified. `
        : '') +
      (reference
        ? 'Node reference bytes with native process ownership; release qualification is separate from availability.'
        : 'Native owned byte processes; release qualification is separate from availability.'),
  };
  const backend = new ProcessBackendRouter({
    maxWorkers: options.maxWorkers,
    capabilities: () => structuredClone(capabilities),
    clock: () => ({
      capability: { ...capabilities.clock },
      nowMs: () => bootstrap.monotonicMillis(),
    }),
    create: (owner) =>
      (reference ? createNodeReferenceBackend : createNativeProcessBackend)({
        owner: { ...owner },
        bootstrap,
        ...sinkOption,
      }),
    createEndpointIdentity: (owner) =>
      createNativeProcessBackend({
        owner: { ...owner },
        bootstrap,
        ...sinkOption,
      }).endpointIdentity,
    ...(nativePipesAvailable
      ? {
          createPipeWorker: (owner: Readonly<import('./types.js').Owner>) => {
            const worker = createNativeProcessBackend({
              owner: { ...owner },
              bootstrap,
              ...sinkOption,
            });
            return {
              transport: worker.pipeTransport,
              diagnosticNativeOwner: () =>
                observeNativeOwner(
                  worker as NativeOwnerDiagnosticProvider,
                  owner,
                ),
              retire: (deadline: number) => worker.retirePipeWorker(deadline),
            };
          },
        }
      : {}),
  });
  return {
    backend,
    endpointIdentityAvailable:
      bootstrap.manifest.worker.endpointIdentity === true,
    nativePipesAvailable,
    oneWayPipesAvailable,
    descriptor: {
      kind: reference ? 'node-reference' : 'rust',
      version: bootstrap.build.version,
      workerIncarnation: null,
      cleanupScope: ownershipScope,
    },
    detail: capabilities.detail ?? '',
    unavailable: null,
  };
}
