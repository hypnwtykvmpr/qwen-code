import { randomBytes, randomUUID } from 'node:crypto';
import { readFile } from 'node:fs/promises';
import os from 'node:os';
import path from 'node:path';
import { performance } from 'node:perf_hooks';
import { McpServer } from '@modelcontextprotocol/sdk/server/mcp.js';
import type { Transport } from '@modelcontextprotocol/sdk/shared/transport.js';
import { z } from 'zod';
import type { NodeReplServerContext } from './mcp-server.js';
import { NodeReplSecurityPolicy } from './security-policy.js';
import { DurableAdmissionService } from './io/admission.js';
import { protectStateRoot } from './io/state-root-protection.js';
import { createDefaultLimits } from './io/limits.js';
import { failure, success } from './io/response.js';
import { formatToolResult } from './io/mcp-response.js';
import {
  ResponseClockTransport,
  type ResponseClockObserver,
} from './io/clock-transport.js';
import { isOperationError, isRequestId } from './io/validation.js';
import { withCurrentOwnerExpiry } from './io/operation-status-projection.js';
import type {
  BackendDescriptor,
  CapabilityName,
  CapabilitiesResult,
  LimitSet,
  LookupResult,
  SessionDescriptor,
} from './io/types.js';
import {
  SessionRegistry,
  createSessionCapabilities,
  sessionHandle,
} from './sessions/registry.js';
import { registerSessionTools } from './sessions/tools.js';
import { parseSessionHandle } from './sessions/handles.js';
import { openOutputStore } from './io/output/store.js';
import { probeMacosPermissions } from './io/macos-permissions.js';
import { probeLinuxDisplay } from './io/linux-display.js';
import { registerArtifactTools } from './io/artifact-tools.js';
import type { OutputStore } from './io/output-contract.js';
import { ManagedOperationBroker } from './io/operations.js';
import { registerOperationTools } from './io/operation-tools.js';
import { createNativeExecution } from './io/native-execution.js';
import { loadOwnershipBootstrap } from './io/native-ownership.js';
import {
  KernelBridgeMeter,
  createManagedIoContext,
} from './io/kernel-io-bridge.js';
import {
  createProcessTreeService,
  setProcessTreeService,
} from './io/process-tree.js';
import { EndpointRegistry } from './io/endpoints.js';
import { createNodeFileEndpointBackend } from './io/file-backend.js';
import { registerEndpointTools } from './io/endpoint-tools.js';
import { registerPipeTools } from './io/pipe-tools.js';
import {
  DesktopLeaseCoordinator,
  setDesktopLeaseCoordinator,
} from './io/desktop-lease.js';
import { registerDesktopTools } from './io/desktop-tools.js';
import { createCopyOperationBroker } from './io/copy-broker.js';
import { PipeEndpointRegistry } from './io/pipe-registry.js';
import type { PipeTransportBackend } from './io/pipe-contract.js';
import { ArtifactQuota } from './io/artifacts/quota.js';
import { DurableShellStore } from './io/shell-store.js';
import { ManagedShellRuntime } from './io/shell-runtime.js';
import { discoverShellEngines } from './io/shell-engines.js';
import { inspectInstalledShells } from './io/shell-inventory.js';
import type { ShellEngineInventory } from './io/shell-engines.js';
import { DiagnosticCollector } from './io/diagnostics.js';
import { createDiagnosticSources } from './io/diagnostic-sources.js';
import { registerDiagnosticTools } from './io/diagnostic-tools.js';
import { composeNativeDiagnosticSummary } from './io/native-diagnostic-summary.js';
import { createDrainController } from './io/drain-controller.js';
import {
  openDrainControlStore,
  DRAIN_RECORD_BASE_BYTES,
  DRAIN_TARGET_RESERVE_BYTES,
  DRAIN_STORE_OVERHEAD_BYTES,
} from './io/drain-store.js';
import {
  drainBodyBudget,
  formatDrainResult,
  registerDrainTools,
} from './io/drain-tools.js';
import type {
  DrainBounds,
  DrainController,
  DrainControlStore,
} from './io/drain-contract.js';
import { createDrainControlDispatcher } from './io/drain-control-dispatch.js';
import {
  DrainControlTransportError,
  openDrainControlTransport,
  type DrainControlTransport,
} from './io/drain-control-transport.js';

export interface ExperimentalServerOptions {
  stateDirectory: string;
  limits?: LimitSet;
  envBaseline?: NodeJS.ProcessEnv;
  /** Defaults to the existing CUA preload behavior; disable for isolated probes. */
  preloadCua?: boolean;
  /** Alternate provisioned artifact root for isolated development/packaging. */
  nativeRoot?: string;
  /** Explicit development comparison; both paths retain native containment. */
  bytePath?: 'rust' | 'node-reference';
  /** Explicit transport injection for isolated integration; no implicit fallback. */
  pipeTransport?: PipeTransportBackend;
  /** Local connection to this broker for the CLI; the executable enables it. */
  controlEnabled?: boolean;
  /**
   * Development-only output-store probes (for example a deterministic write
   * fault). The executable passes none and no MCP input reaches them.
   */
  storeProbes?: import('./io/output/store.js').OutputStoreProbes;
  /**
   * Development-only native frame trace (data, EOF and terminal decisions).
   * The executable passes none and no MCP input reaches it.
   */
  nativeTrace?: (event: Record<string, unknown>) => void;
}

/** Failed startup still owns resources until this exact cleanup succeeds. */
export class ExperimentalStartupFailure extends AggregateError {
  constructor(
    startupError: unknown,
    cleanupError: unknown,
    readonly retryCleanup: () => Promise<void>,
  ) {
    super(
      [startupError, cleanupError],
      'Experimental server startup failed and owned cleanup remains pending.',
    );
    this.name = 'ExperimentalStartupFailure';
  }
}

class ExperimentalMcpServer extends McpServer {
  /** Each tool's own zod input schema, for structural re-validation. */
  private readonly inputSchemas = new Map<string, z.ZodObject<z.ZodRawShape>>();

  constructor(
    info: ConstructorParameters<typeof McpServer>[0],
    options: ConstructorParameters<typeof McpServer>[1],
    private readonly responseObserver: ResponseClockObserver,
  ) {
    super(info, options);
  }

  /**
   * Take each registered tool's own schema and guard its handler. A handler
   * that throws must not surface as the SDK's bare text error, which is
   * indistinguishable from its own input rejection.
   */
  installToolGuards(limits: LimitSet): void {
    const registered = (
      this as unknown as {
        _registeredTools?: Record<
          string,
          {
            inputSchema?: z.ZodTypeAny;
            handler?: unknown;
            update: (updates: { callback: unknown }) => void;
          }
        >;
      }
    )._registeredTools;
    if (registered === undefined) return;
    for (const [name, tool] of Object.entries(registered)) {
      if (tool.inputSchema !== undefined)
        this.inputSchemas.set(
          name,
          tool.inputSchema as z.ZodObject<z.ZodRawShape>,
        );
      const handler = tool.handler;
      if (typeof handler !== 'function') continue;
      const original = handler as (...inner: unknown[]) => unknown;
      tool.update({
        callback: async (...inner: unknown[]) => {
          try {
            return await original(...inner);
          } catch (error) {
            // A handler that throws a structured operation error already said
            // what happened, including whether a retry can succeed. Preserve it
            // rather than flattening every throw into a non-retryable INTERNAL.
            if (
              isOperationError(error, {
                maxAlternatives: limits.records.paginationMax,
              })
            ) {
              return formatToolResult(failure(error));
            }
            return formatToolResult(
              failure({
                code: 'INTERNAL',
                phase: 'running',
                message:
                  error instanceof Error
                    ? error.message
                    : 'The tool handler failed.',
                retryable: false,
                certainty: 'uncertain',
              }),
            );
          }
        },
      });
    }
  }

  /** First schema issue for a rejected call; null when valid or unknown. */
  validateInput(tool: string, args: Record<string, unknown>) {
    const schema = this.inputSchemas.get(tool);
    if (schema === undefined) return null;
    const parsed = schema.safeParse(args);
    if (parsed.success) return null;
    const issue = parsed.error.issues[0];
    const dimension =
      issue === undefined || issue.path.length === 0
        ? null
        : issue.path.join('.');
    return {
      dimension,
      message: `${tool} rejected its input${
        dimension === null ? '' : ` at ${dimension}`
      }: ${issue?.message ?? 'invalid arguments'}`,
    };
  }

  override connect(transport: Transport): Promise<void> {
    return super.connect(
      new ResponseClockTransport(transport, {
        ...this.responseObserver,
        validateInput: (tool, args) => this.validateInput(tool, args),
      }),
    );
  }
}

async function packageVersion(): Promise<string> {
  const value: unknown = JSON.parse(
    await readFile(new URL('../package.json', import.meta.url), 'utf8'),
  );
  if (
    typeof value !== 'object' ||
    value === null ||
    !('version' in value) ||
    typeof value.version !== 'string'
  ) {
    throw new Error('Package version is unavailable.');
  }
  return value.version;
}

function platformIdentity(): CapabilitiesResult['host'] {
  const platform = process.platform;
  const arch = process.arch;
  if (
    !['win32', 'darwin', 'linux'].includes(platform) ||
    (arch !== 'x64' && arch !== 'arm64')
  ) {
    throw new Error(
      'The experimental backend supports Windows, macOS and Linux on x64 or arm64.',
    );
  }
  return {
    os:
      platform === 'win32'
        ? 'windows'
        : platform === 'darwin'
          ? 'macos'
          : 'linux',
    arch,
    osBuild: os.release(),
    libc: null,
  };
}

/** The terminal sentence a host can honour: ConPTY exists only on Windows. */
export function nativeTerminalDetail(platform: NodeJS.Platform): string {
  return platform === 'win32'
    ? 'Native terminal protocol v1 with explicit input/output streams, resize, directional close and retained cleanup ownership. Supported on Windows 11 build 26100 and later, where ConPTY is always present; a host without a usable ConPTY refuses a terminal launch with NATIVE_CONSOLE_FAILED.'
    : 'Native terminal protocol v1 with explicit input/output streams, resize, directional close and retained cleanup ownership.';
}

export async function createExperimentalNodeReplMcpServer(
  context: NodeReplServerContext,
  options: ExperimentalServerOptions,
) {
  const diagnosticCollector = new DiagnosticCollector({
    nowIso: () => new Date().toISOString(),
    instrumentedStages: ['admission', 'queue', 'rendering'],
  });
  const limits = structuredClone(options.limits ?? createDefaultLimits());
  const globalEvaluations =
    limits.sessions.maxAdmitted *
    (limits.js.concurrentPerSession + limits.js.queuedPerSession);
  if (
    !Number.isSafeInteger(globalEvaluations) ||
    globalEvaluations < 0 ||
    !Number.isSafeInteger(limits.sessions.maxAdmitted) ||
    limits.sessions.maxAdmitted < 0 ||
    !Number.isSafeInteger(limits.js.queuedPerSession) ||
    limits.js.queuedPerSession < 0 ||
    limits.js.concurrentPerSession !== 1
  ) {
    throw new RangeError(
      'Session capacities must be exact non-negative integers with one concurrent evaluation per session.',
    );
  }
  const host = platformIdentity();
  const version = await packageVersion();
  const envBaseline = { ...(options.envBaseline ?? process.env) };
  const inventory = await inspectInstalledShells(envBaseline);
  const engines = inventory.engines;
  const capabilities = createSessionCapabilities();
  const kernelBridgeMeter = new KernelBridgeMeter();
  const native = createNativeExecution({
    maxWorkers: limits.threads.maxWorkers,
    control: {
      queueMaxBytes: limits.control.queueMaxBytes,
      priorityReserveBytes: limits.control.priorityReserveBytes,
    },
    ...(options.nativeRoot === undefined ? {} : { root: options.nativeRoot }),
    ...(options.bytePath === undefined ? {} : { bytePath: options.bytePath }),
    ...(options.nativeTrace === undefined
      ? {}
      : { trace: options.nativeTrace }),
    diagnostics: diagnosticCollector,
  });
  // The native stages exist only when a native backend is wired: declaring them
  // without one would report an observed zero for a stage that cannot produce.
  if (native.backend !== null) {
    diagnosticCollector.declareStage('native-dispatch');
    diagnosticCollector.declareStage('first-byte');
  }
  const ownership = loadOwnershipBootstrap(
    options.nativeRoot === undefined ? {} : { root: options.nativeRoot },
  );
  const desktopLock = ownership.available
    ? ownership.bootstrap.desktopLock
    : undefined;
  const terminalProtocol = native.backend?.capabilities().terminalProtocol;
  const terminalSupported =
    terminalProtocol === 1 &&
    typeof native.backend?.allocateTerminalStreams === 'function' &&
    typeof native.backend?.spawnTerminal === 'function' &&
    typeof native.backend?.resizeTerminal === 'function' &&
    typeof native.backend?.closeTerminal === 'function';
  const terminalDetail =
    native.backend === null
      ? native.detail
      : terminalProtocol !== 1
        ? 'The selected backend does not advertise terminal protocol v1.'
        : terminalSupported
          ? nativeTerminalDetail(process.platform)
          : 'The selected backend lacks required terminal entry points.';
  capabilities.features['io.terminal'] = terminalSupported
    ? { supported: true, detail: terminalDetail }
    : {
        supported: false,
        reason:
          native.backend === null
            ? 'platform-unavailable'
            : terminalProtocol !== 1
              ? 'version-mismatch'
              : 'not-implemented',
        detail: terminalDetail,
      };
  const pipeTransport =
    options.pipeTransport ??
    (native.nativePipesAvailable ? native.backend!.pipeTransport : null);
  const pipeCapabilities = pipeTransport?.capabilities();
  if (pipeCapabilities?.listen && pipeCapabilities.connect)
    capabilities.features['io.pipe.local-duplex'] = {
      supported: true,
      detail:
        pipeCapabilities.detail ??
        'Native duplex pipes with bounded transport and retained cleanup ownership.',
    };
  else if (pipeTransport !== null)
    // A provisioned transport that reports itself unavailable - including a
    // worker hello that denies user pipes - is still a real answer.
    capabilities.features['io.pipe.local-duplex'] = {
      supported: false,
      reason: 'not-implemented',
      detail:
        pipeCapabilities?.detail ??
        'Native duplex pipes with bounded transport and retained cleanup ownership.',
    };
  // The manifest provisions the one-way adapter; an adopted worker hello may
  // only narrow it (api.md:205). The transport reports `oneWay` false until a
  // hello declares the adapter, so that value alone is never read as a denial:
  // the pipe worker starts on first use, and the answer is re-read on every
  // capability reply so a narrowed hello takes effect.
  const applyOneWayCapability = () => {
    const declared = pipeTransport?.capabilities();
    const narrowed =
      declared?.oneWayNarrowed === true ||
      (declared !== undefined && declared.listen === false);
    capabilities.features['io.pipe.named-one-way'] =
      native.oneWayPipesAvailable && !narrowed
        ? {
            supported: true,
            detail:
              'Native one-way named pipes with one declared direction and a one-direction close.',
          }
        : {
            supported: false,
            reason: 'not-implemented',
            detail:
              declared?.detail ??
              'Native one-way named pipes with one declared direction and a one-direction close.',
          };
  };
  applyOneWayCapability();
  if (native.backend !== null) {
    capabilities.features['io.process.spawn'] = {
      supported: true,
      detail: native.detail,
    };
    // Cleanup follows the scope the worker declared, never the platform default.
    const ownership = native.backend.capabilities().ownership;
    const cleanupCapability =
      ownership === 'job'
        ? 'io.cleanup.job'
        : ownership === 'cgroup'
          ? 'io.cleanup.cgroup'
          : 'io.cleanup.process-group';
    const cleanupDetail =
      ownership === 'job'
        ? 'Creation-time owned process Jobs with observed cleanup.'
        : ownership === 'cgroup'
          ? 'Atomic cgroup v2 placement with a proved empty-container observation.'
          : 'Owned process groups with observed exit; emptiness cannot be proved.';
    const processNoun =
      ownership === 'job'
        ? 'one owned Job'
        : ownership === 'cgroup'
          ? 'one owned cgroup'
          : 'one owned process group';
    capabilities.features[cleanupCapability] = {
      supported: true,
      detail: cleanupDetail,
    };
    if (native.backend.capabilities().pipeline === true)
      capabilities.features['io.process.pipeline'] = {
        supported: true,
        detail:
          native.backend.capabilities().pipelineConsumerRelay === 1
            ? 'Native linear byte pipelines with strict or managed consumer completion, bounded internal relays, selective stage cleanup and per-stage stderr.' +
              (native.backend.capabilities().pipelineStageDeadlines === 1
                ? ' Fixed or inherited stage deadlines are supported.'
                : ' Explicit stage deadlines are unavailable.')
            : native.backend.capabilities().pipelineStageDeadlines === 1
              ? `Native linear byte pipelines with strict completion, ${processNoun}, per-stage stderr and fixed or inherited stage deadlines. Consumer completion is unavailable.`
              : `Native linear byte pipelines with strict completion, ${processNoun} and per-stage stderr. Consumer completion and explicit stage deadlines are unavailable.`,
      };
  } else {
    capabilities.features['io.process.spawn'] = {
      supported: false,
      reason: 'platform-unavailable',
      detail: native.detail,
    };
  }
  capabilities.features['io.shell'] = {
    supported: false,
    reason: 'not-implemented',
    detail: `Observed installed engines${inventory.complete ? '' : ' (scan incomplete)'}: ${engines.join(', ') || '(none)'}. Managed shell execution requires native ownership and a verified engine probe.`,
  };
  if (native.endpointIdentityAvailable) {
    for (const capability of ['io.file.source', 'io.file.sink'] as const)
      capabilities.features[capability] = {
        supported: true,
        detail:
          'Bounded Node file I/O with native stream identity and retained cleanup ownership.',
      };
  }
  if (native.endpointIdentityAvailable)
    capabilities.features['io.copy'] = {
      supported: true,
      detail:
        'Bounded Node reference file copying with native endpoint identity; native acceleration is not qualified.',
    };
  capabilities.features['io.artifact.export'] = {
    supported: true,
    detail:
      'Installation-scoped retained artifact tools; no live session required.',
  };
  capabilities.features['io.read.line-timestamps'] = {
    supported: true,
    detail:
      'Retained artifact rendering where observed timing was captured; missing timing remains explicit.',
  };
  capabilities.features['io.tee'] = {
    supported: true,
    detail:
      'Output tee sinks are declared on an operation and written from the capture store as bytes are retained (src/io/output/capture-store.ts:428-449). A tee requires an admitted managed operation; no sink kind or tee qualification beyond a file sink is claimed.',
  };
  capabilities.features['io.hash'] = {
    supported: true,
    detail:
      'SHA-256 digests are computed while capturing a stream (src/io/output/capture-store.ts:249-250, :785-801) and while copying with hash requested (src/io/copy.ts:511-512, :706-711). Only sha-256 is claimed.',
  };
  protectStateRoot(path.resolve(options.stateDirectory));
  const admission = await DurableAdmissionService.open({
    diagnostics: diagnosticCollector,
    directory: path.resolve(options.stateDirectory),
    capacity: {
      'sessions.admitted': limits.sessions.maxAdmitted,
      'js.admittedGlobal': globalEvaluations,
      'operations.activeGlobal': limits.operations.activeGlobal,
      'processes.global': limits.processes.global,
      'streams.global': limits.streams.global,
      'listeners.global': limits.listeners.global,
      'processes.ptyGlobal': limits.processes.ptyGlobal,
    },
    maxRecords: limits.records.maxRecords,
    retentionMs: limits.records.requestRetentionMs,
  });
  const brokerInstance = randomUUID();
  // The kernel gate classifies each facade call into one of these functions
  // (src/runtime/desktop-host.mjs), and admits it through the lease whenever the
  // kernel preloads Computer Use. Admission is not a host test: the report
  // claims none of them until one has run on this host.
  const browserGated = options.preloadCua ?? true;
  // macOS host permissions are separate TCC grants and are read with
  // prompt-free predicates so the capability report can attribute them
  // individually; a grant is not a support claim.
  const macosPermissions = probeMacosPermissions();
  const linuxDisplay = probeLinuxDisplay();
  // macOS permissions and the Linux display are separate platform facts; each
  // facade carries only the attributions that apply to it.
  const platformDetail = (name: CapabilityName): string => {
    const macos =
      name === 'io.desktop.accessibility'
        ? macosPermissions.accessibilityDetail
        : name === 'io.desktop.screenshot'
          ? macosPermissions.screenRecordingDetail
          : null;
    const parts: string[] = [];
    if (macos !== null) parts.push(macos);
    if (
      linuxDisplay.applicable &&
      (name === 'io.desktop.accessibility' ||
        name === 'io.desktop.apps' ||
        name === 'io.desktop.screenshot' ||
        name === 'io.desktop.input')
    )
      parts.push(
        linuxDisplay.x11Detail,
        linuxDisplay.xwaylandDetail,
        linuxDisplay.waylandDetail,
      );
    return parts.length === 0 ? '' : ' ' + parts.join(' ');
  };
  const desktopFacades: ReadonlyArray<[CapabilityName, string]> = [
    [
      'io.desktop.browser',
      'Browser automation is admitted through the desktop lease in the kernel: every browser facade call, and every call on a handle an earlier call returned, needs the lease and settles as one in-flight action. A browser runtime must also be present.',
    ],
    [
      'io.desktop.apps',
      'App discovery and app handles are admitted through the desktop lease in the kernel: every getApp call, and every call on a handle an earlier call returned, needs the lease and settles as one in-flight action.',
    ],
    [
      'io.desktop.accessibility',
      'Accessibility state reads are admitted through the desktop lease in the kernel: every state read needs the lease, settles as one in-flight action and returns text stamped with the desktop epoch and observation time.',
    ],
    [
      'io.desktop.screenshot',
      'Screen capture is admitted through the desktop lease in the kernel: every capture needs the lease and settles as one in-flight action.',
    ],
    [
      'io.desktop.input',
      'Keyboard and pointer input is admitted through the desktop lease in the kernel: every action needs the lease and settles as one in-flight action, and an element reference is accepted only under the lease that observed it.',
    ],
  ];
  const admissible = new Set<CapabilityName>(
    browserGated ? desktopFacades.map(([name]) => name) : [],
  );
  const desktopLease = new DesktopLeaseCoordinator({
    hostId: admission.installationId,
    brokerInstance,
    now: () => Date.now(),
    capabilities: () => capabilities,
    admits: (name) => admissible.has(name),
    ...(desktopLock === undefined
      ? {}
      : { lock: desktopLock, lockScope: admission.installationId }),
  });
  setDesktopLeaseCoordinator(desktopLease);
  capabilities.features['io.desktop.lease'] = {
    supported: true,
    detail:
      desktopLock === undefined
        ? 'Single-process broker-scoped desktop lease with epoch, expiry, in-flight accounting and bounded quiesce. The provisioned addon exports no per-login lock, so a second broker process is not excluded; every other desktop capability remains unavailable until tested on this host.'
        : desktopLock.handoff === undefined
          ? 'Cross-process per-login desktop lease with epoch, expiry, in-flight accounting and bounded quiesce, held by a native lock record. This addon cannot rewrite the record on handoff, so an in-process handoff keeps the lock while the record still names the acquiring session; every other desktop capability remains unavailable until tested on this host.'
          : 'Cross-process per-login desktop lease with epoch, expiry, in-flight accounting and bounded quiesce. A handoff rewrites the native record to the successor, so another process reads the real holder; every other desktop capability remains unavailable until tested on this host.',
  };
  for (const [name, sentence] of desktopFacades)
    capabilities.features[name] = browserGated
      ? {
          supported: false,
          reason: 'not-implemented',
          detail:
            sentence +
            ' The kernel must load @qwen-code/cua-sdk. No test of this function has run on this host, so support is not claimed.' +
            platformDetail(name),
        }
      : {
          supported: false,
          reason: 'delegation-unavailable',
          detail:
            name === 'io.desktop.browser'
              ? 'The kernel does not preload Computer Use, so no browser facade exists to gate.'
              : 'The kernel does not preload Computer Use, so no desktop facade exists to gate.' +
                platformDetail(name),
        };
  let registry: SessionRegistry;
  let recoveredOutput: OutputStore | undefined;
  let shellStore: DurableShellStore | undefined;
  let shellInventory: ShellEngineInventory | undefined;
  const diskQuota = new ArtifactQuota({
    installationBytes: limits.artifacts.perInstallationBytes,
    operationBytes: limits.artifacts.perOperationBytes,
  });
  try {
    await admission.recover();
    shellStore = await DurableShellStore.open({
      directory: path.resolve(options.stateDirectory),
      quota: diskQuota,
      maxRecords: limits.records.maxRecords,
    });
    recoveredOutput = await openOutputStore(
      {
        diagnostics: diagnosticCollector,
        artifactQuota: diskQuota,
        directory: path.resolve(options.stateDirectory),
        installationId: admission.installationId,
        hostId: admission.installationId,
        brokerInstance,
        limits,
        retryTimestamp: () => admission.retryTimestamp(),
        backend: native.descriptor.kind,
        version,
      },
      options.storeProbes ?? {},
    );
    if (native.backend !== null) {
      shellInventory = await discoverShellEngines({
        backend: native.backend,
        owner: {
          hostId: admission.installationId,
          brokerInstance,
          sessionId: 's-' + randomUUID(),
          generation: 1,
        },
        cwd: process.cwd(),
        env: Object.fromEntries(
          Object.entries(envBaseline).filter(
            (pair): pair is [string, string] => pair[1] !== undefined,
          ),
        ),
        limits,
        mintRequestId: () =>
          'r1.' +
          admission.retryTimestamp() +
          '.' +
          randomBytes(16).toString('hex'),
      });
      if (shellInventory.engines.length > 0)
        capabilities.features['io.shell'] = {
          supported: true,
          detail:
            'Managed byte-mode shells: ' +
            shellInventory.engines
              .map((e) => e.engine + ' ' + e.version)
              .join(', ') +
            '. Other observed engines' +
            (inventory.complete ? '' : ' (scan incomplete)') +
            ': ' +
            engines
              .filter(
                (e) => !shellInventory!.engines.some((v) => v.engine === e),
              )
              .join(', ') +
            '. Terminal adapters remain unfinished; versions refresh on host restart.' +
            (native.backend?.capabilities().rawCommandLine === true
              ? ' Structured .cmd/.bat files are available through cmdFile.'
              : ' This native bundle does not support structured command files.'),
        };
      else if (native.backend?.capabilities().rawCommandLine === true)
        capabilities.features['io.shell'] = {
          supported: true,
          detail:
            'Structured .cmd/.bat files are available through cmdFile; no managed shell engine was discovered.',
        };
    }
    registry = new SessionRegistry({
      diagnostics: diagnosticCollector,
      admission,
      hostId: admission.installationId,
      brokerInstance,
      limits,
      capabilities,
      nativeBackend: native.descriptor,
      reservations: {
        session: 'sessions.admitted',
        evaluation: 'js.admittedGlobal',
      },
      runtime: {
        homeDir: context.homeDir,
        tmpRootDir: context.tmpRootDir,
        readableRoots: [...context.readableRoots],
        policy: NodeReplSecurityPolicy.default(),
        envBaseline,
        moduleRoots: [...(context.moduleRoots ?? [])],
        preloadCua: options.preloadCua ?? true,
        managedIo: (cell) =>
          createManagedIoContext(
            {
              registry,
              broker: operations,
              admission,
              limits,
              pipes,
              meter: kernelBridgeMeter,
            },
            cell,
          ),
        operationArtifacts: (session, operation) => {
          const read = operations.status({ session, operation });
          return read.ok ? read.value.artifacts : [];
        },
      },
    });
  } catch (error) {
    await shellInventory?.dispose().catch(() => undefined);
    await native.backend?.dispose().catch(() => undefined);
    await recoveredOutput?.close().catch(() => undefined);
    await admission.close().catch(() => undefined);
    throw error;
  }
  const output = recoveredOutput;
  const identity = native.endpointIdentityAvailable
    ? native.backend!.endpointIdentity
    : null;
  const files =
    identity === null
      ? null
      : createNodeFileEndpointBackend({
          nowMs: () => identity.clock().nowMs(),
        });
  const processTree = createProcessTreeService(
    ownership.available ? ownership.bootstrap.processTreeSnapshot : undefined,
  );
  setProcessTreeService(processTree);
  capabilities.features['io.process.tree'] = processTree.supported
    ? { supported: true, detail: processTree.detail }
    : {
        supported: false,
        reason: 'not-implemented',
        detail: processTree.detail,
      };

  const endpoints = new EndpointRegistry({
    diagnostics: diagnosticCollector,
    registry,
    admission,
    output,
    identity,
    files,
  });
  const pipes = new PipeEndpointRegistry({
    diagnostics: diagnosticCollector,
    registry,
    admission,
    output,
    transport: pipeTransport,
  });
  const copy = createCopyOperationBroker({
    diagnostics: diagnosticCollector,
    registry,
    admission,
    endpoints: {
      borrow: (input) =>
        input.stream.kind === 'pipe'
          ? pipes.borrow(input)
          : endpoints.borrow(input),
    },
    files,
    identity,
  });
  const shell =
    shellInventory === undefined
      ? undefined
      : new ManagedShellRuntime({
          engines: shellInventory,
          store: shellStore!,
        });
  const operations = new ManagedOperationBroker({
    diagnostics: diagnosticCollector,
    ...(options.nativeTrace === undefined
      ? {}
      : { trace: options.nativeTrace }),
    ...(shell === undefined ? {} : { shell }),
    registry,
    admission,
    output,
    backend: native.backend,
    backendUnavailable: native.unavailable,
    nativeKind: native.descriptor.kind,
    endpoints,
    pipes,
    copy,
  });
  let drainStore: DrainControlStore | undefined;
  let drain: DrainController | undefined;
  let controlTransport: DrainControlTransport | undefined;
  let controlStartupCleanup: (() => Promise<void>) | undefined;
  let disposal: Promise<void> | undefined;
  const dispose = (): Promise<void> => {
    if (!disposal) {
      disposal = (async () => {
        const errors: unknown[] = [];
        try {
          if (controlStartupCleanup !== undefined) {
            await controlStartupCleanup();
            controlStartupCleanup = undefined;
          }
          if (controlTransport !== undefined) {
            const closed = await controlTransport.close();
            if (!closed.complete)
              throw new Error(
                'Broker control connection cleanup remains pending.',
              );
          }
        } catch (error) {
          errors.push(error);
        }
        try {
          // Calling dispose synchronously revokes session intake and claims;
          // operation cleanup can then progress while kernels are retiring.
          const sessions = registry.dispose();
          const managed = operations.dispose();
          const closingDrain = drain?.close();
          const results = await Promise.allSettled([
            sessions,
            managed,
            closingDrain,
          ]);
          for (const result of results) {
            if (result.status === 'rejected') errors.push(result.reason);
          }
          const managedResult = results[1];
          if (managedResult.status === 'fulfilled') {
            const pending = managedResult.value;
            if (pending.pending.length || pending.outstandingCleanup.length)
              throw new Error('Managed operation cleanup is pending.');
          }
          const drainResult = results[2];
          if (
            drainResult.status === 'fulfilled' &&
            drainResult.value !== undefined &&
            !drainResult.value.ok
          )
            errors.push(drainResult.value.error);
        } catch (error) {
          errors.push(error);
        }
        if (shellInventory !== undefined) {
          const closed = await shellInventory.dispose();
          if (!closed.complete)
            errors.push(new Error('Shell discovery cleanup remains pending.'));
        }
        if (native.backend !== null) {
          try {
            const retired = await native.backend.dispose();
            if (!retired.complete)
              throw new Error(
                `Native cleanup is pending for ${retired.pending.length} process claims and ${retired.pendingEndpoints.length} endpoint identities.`,
              );
          } catch (error) {
            errors.push(error);
          }
        }
        // A pending broker task may still finish an accepted append or publish
        // its final manifest. Keep storage and its journal open for that owner.
        if (errors.length)
          throw new AggregateError(
            errors,
            'Experimental server cleanup is pending.',
          );
        try {
          const closed = await output.close();
          if (!closed.ok) throw closed.error;
          if (!closed.value.complete)
            throw new Error(
              `Output cleanup is pending for ${closed.value.pending.length} streams.`,
            );
          const sessions = await registry.reconcile();
          if (!sessions.complete)
            throw new Error(
              `Session cleanup is pending for ${sessions.retiring.length} sessions.`,
            );
        } catch (error) {
          errors.push(error);
        }
        if (errors.length)
          throw new AggregateError(
            errors,
            'Experimental server cleanup failed.',
          );
        // Pending resource owners must retain their journal and installation
        // lock. A later dispose call reconciles them before persistence closes.
        if (drainStore !== undefined) {
          const closed = await drainStore.close();
          if (!closed.ok) throw closed.error;
        }
        await admission.close();
        setDesktopLeaseCoordinator(null);
      })();
      disposal = disposal.catch((error: unknown) => {
        disposal = undefined;
        throw error;
      });
    }
    return disposal;
  };
  try {
    const recordBytes =
      DRAIN_RECORD_BASE_BYTES +
      limits.operations.activeGlobal * DRAIN_TARGET_RESERVE_BYTES +
      limits.managed.resultMaxBytes;
    const drainBounds: DrainBounds = {
      maxRecords: limits.drain.maxRecords,
      maxTargets: limits.operations.activeGlobal,
      maxRecordBytes: recordBytes,
      maxStoreBytes:
        DRAIN_STORE_OVERHEAD_BYTES +
        limits.drain.maxRecords * 2 * (recordBytes + 1),
      resultMaxBytes: drainBodyBudget(limits.managed.resultMaxBytes),
      errorMaxBytes: drainBodyBudget(limits.managed.resultMaxBytes),
      paginationMax: limits.records.paginationMax,
      requestRetentionMs: limits.records.requestRetentionMs,
    };
    drainStore = await openDrainControlStore({
      directory: path.resolve(options.stateDirectory),
      installationId: admission.installationId,
      bounds: drainBounds,
    });
    const createdDrain = await createDrainController({
      store: drainStore,
      admission: admission.createDrainCoordinator({
        brokerInstance,
        bounds: drainBounds,
      }),
      sources: [operations.drainSource(), copy.drainSource()],
      brokerInstance,
      bounds: drainBounds,
      clock: () => ({
        continuousMs: performance.now(),
        at: new Date().toISOString(),
        retryTimestamp: admission.retryTimestamp(),
      }),
      schedule: (delay, callback) => {
        const timer = setTimeout(callback, Math.min(delay, 2_147_483_647));
        timer.unref();
        return () => clearTimeout(timer);
      },
    });
    if (!createdDrain.ok) throw createdDrain.error;
    drain = createdDrain.value;
    const backend: BackendDescriptor = {
      broker: { kind: 'typescript', version },
      kernel: { kind: 'node-persistent', nodeVersion: process.version },
      native: structuredClone(native.descriptor),
    };
    const server = new ExperimentalMcpServer(
      { name: 'node-repl', version },
      {
        instructions:
          'Open an explicit session before JavaScript execution. Persist session descriptors and request IDs. Use io_capabilities for the retry timestamp; never replay uncertain work.',
      },
      {
        onBoundary: (fact) => diagnosticCollector.error(fact),
        selectOwner: (request) => {
          if (!('method' in request) || request.method !== 'tools/call')
            return null;
          const args = request.params?.['arguments'];
          if (typeof args !== 'object' || args === null || Array.isArray(args))
            return null;
          const handle = 'session' in args ? args.session : undefined;
          if (typeof handle !== 'string') return null;
          const owner = parseSessionHandle(handle);
          if (
            owner === null ||
            owner.hostId !== admission.installationId ||
            owner.brokerInstance !== brokerInstance
          )
            return null;
          // Attribution uses the supplied identity, never a current-generation
          // relabel or an activity-producing session lookup.
          return { sessionId: owner.sessionId, generation: owner.generation };
        },
      },
    );
    registerSessionTools(server, { registry });
    registerArtifactTools(server, output, limits.managed.resultMaxBytes);
    registerOperationTools(server, {
      broker: operations,
      registry,
      resultMaxBytes: limits.managed.resultMaxBytes,
    });
    registerDrainTools(server, drain, limits.managed.resultMaxBytes);
    registerEndpointTools(server, { broker: operations, registry, pipes });
    registerPipeTools(server, { pipes, registry });
    registerDesktopTools(server, { registry, coordinator: desktopLease });
    registerDiagnosticTools(server, {
      collector: diagnosticCollector,
      sources: createDiagnosticSources({
        identity: {
          hostId: admission.installationId,
          brokerInstance,
          protocolVersion: limits.protocolVersion,
        },
        backend,
        limits: {
          paginationMax: limits.records.paginationMax,
          resultMaxBytes: limits.managed.resultMaxBytes,
          drainMaxRecords: limits.drain.maxRecords,
        },
        admission,
        registry,
        output,
        native: (selector) =>
          composeNativeDiagnosticSummary({
            workers:
              native.backend === null
                ? { available: true, value: [] }
                : native.backend.diagnosticNativeWorkers(selector ?? undefined),
            operations: operations.diagnosticNativeOperations(
              selector ?? undefined,
            ),
            endpoints: [
              endpoints.diagnosticNativeEndpoints(selector ?? undefined),
              pipes.diagnosticNativeEndpoints(selector ?? undefined),
            ],
            ...(selector === null ? {} : { selector }),
          }),
        nowIso: () => new Date().toISOString(),
        layers: {
          limits: {
            queuedGlobal: limits.bytes.queuedGlobal,
            controlQueueMaxBytes: limits.control.queueMaxBytes,
            controlPriorityReserveBytes: limits.control.priorityReserveBytes,
          },
          workerTransport: () =>
            native.backend?.diagnosticTransportBytes() ?? {
              inbound: 0,
              outboundData: 0,
              outboundControl: 0,
            },
          kernelBridge: () => kernelBridgeMeter.held,
        },
        drain: {
          implemented: true,
          get active() {
            return drain!.diagnosticSnapshot().active;
          },
          get retained() {
            return drain!.diagnosticSnapshot().retained;
          },
        },
      }),
    });
    server.registerTool(
      'io_capabilities',
      {
        title: 'I/O capabilities',
        description:
          'Report implemented features, effective limits and the retry timestamp without starting work.',
        inputSchema: {},
        annotations: {
          readOnlyHint: true,
          destructiveHint: false,
          idempotentHint: true,
          openWorldHint: false,
        },
      },
      async () => {
        applyOneWayCapability();
        const result: CapabilitiesResult = {
          protocolVersion: limits.protocolVersion,
          hostId: admission.installationId,
          brokerInstance,
          retryTimestamp: admission.retryTimestamp(),
          serverTime: '',
          host,
          cwd: path.resolve(context.cwd),
          defaultShell:
            shellInventory?.engines[0] === undefined
              ? null
              : {
                  engine: shellInventory.engines[0].engine,
                  path: shellInventory.engines[0].path,
                  version: shellInventory.engines[0].version,
                },
          profiles: {
            supported: false,
            detail:
              'Shell startup profiles are selected explicitly per request; configuration profile switching is unavailable.',
          },
          terminal: {
            supported: terminalSupported,
            detail: terminalDetail,
          },
          backend,
          capabilities: structuredClone(capabilities),
          limits: structuredClone(limits),
          timings: diagnosticCollector.timingSummary().samples,
        };
        const envelope = success(result);
        result.serverTime = envelope.response.serverTime;
        return formatToolResult(envelope);
      },
    );
    server.registerTool(
      'process_tree',
      {
        title: 'Observe the process tree',
        description:
          'Read-only process tree from one native snapshot: parent links verified by creation time, optional image path and command line for selected nodes, never terminates anything.',
        inputSchema: {
          rootPid: z.number().int().positive().max(0xffff_ffff).optional(),
          rootCreatedAt: z.number().int().nonnegative().optional(),
          imageName: z.string().min(1).max(260).optional(),
          include: z
            .object({
              imagePath: z.boolean().optional(),
              commandLine: z.boolean().optional(),
            })
            .strict()
            .optional(),
          maxNodes: z.number().int().positive().max(8192).optional(),
        },
        annotations: {
          readOnlyHint: true,
          destructiveHint: false,
          idempotentHint: true,
          openWorldHint: false,
        },
      },
      async (input) => formatToolResult(processTree.snapshot(input)),
    );

    server.registerTool(
      'io_lookup',
      {
        title: 'Look up a request',
        description:
          'Recover the retained record for a request ID without executing or replaying work.',
        inputSchema: { requestId: z.string().min(1) },
        annotations: {
          readOnlyHint: true,
          destructiveHint: false,
          idempotentHint: true,
          openWorldHint: false,
        },
      },
      async ({ requestId }, extra) => {
        if (!isRequestId(requestId))
          return formatToolResult(
            failure({
              code: 'ARGUMENT_INVALID',
              phase: 'lookup',
              message: 'requestId is not a supported canonical identity.',
              retryable: false,
            }),
          );
        try {
          const record = await admission.lookup(requestId);
          const retainedDrain = drain!.lookup(requestId);
          let result: LookupResult =
            record?.lookup ??
            (retainedDrain === null
              ? {
                  lookupKind: 'unknown-or-expired',
                  requestId,
                }
              : { lookupKind: 'drain', drain: structuredClone(retainedDrain) });
          if (result.lookupKind === 'endpoint') {
            const current = operations.endpointLookup(requestId);
            if (current !== null)
              result = { lookupKind: 'endpoint', endpoint: current };
          }
          if (result.lookupKind === 'operation') {
            const current =
              copy.lookup(requestId) ?? operations.lookupLiveOperation(record);
            result = {
              lookupKind: 'operation',
              operation: withCurrentOwnerExpiry(
                current ?? result.operation,
                registry,
              ),
            };
          }
          let session: SessionDescriptor | null = null;
          if (record?.owner)
            session = registry.describe(
              sessionHandle(
                record.owner.sessionId,
                record.owner.generation,
                record.owner,
              ),
            );
          return result.lookupKind === 'drain'
            ? formatDrainResult(
                success(result),
                limits.managed.resultMaxBytes,
                result.drain.drainId,
                extra.requestId,
              )
            : formatToolResult(success(result, session));
        } catch (error) {
          if (
            isOperationError(error, {
              maxAlternatives: limits.records.paginationMax,
            })
          ) {
            return formatToolResult(failure(error));
          }
          return formatToolResult(
            failure({
              code: 'INTERNAL',
              phase: 'lookup',
              message:
                error instanceof Error
                  ? error.message
                  : 'Request lookup failed.',
              retryable: false,
              certainty: 'uncertain',
            }),
          );
        }
      },
    );
    server.installToolGuards(limits);
    if (options.controlEnabled === true) {
      try {
        controlTransport = await openDrainControlTransport({
          directory: path.resolve(options.stateDirectory),
          installationId: admission.installationId,
          brokerInstance,
          installationLifetimeOwned: true,
          resultMaxBytes: limits.managed.resultMaxBytes,
          requestMaxBytes: limits.bytes.ioControlFrameMax,
          dispatch: createDrainControlDispatcher({
            controller: drain,
            resultMaxBytes: limits.managed.resultMaxBytes,
            installationId: admission.installationId,
            brokerInstance,
            retryTimestamp: () => admission.retryTimestamp(),
          }),
        });
      } catch (error) {
        if (error instanceof DrainControlTransportError)
          controlStartupCleanup = error.retryCleanup;
        throw error;
      }
    }
    return {
      server,
      registry,
      admission,
      output,
      operations,
      native,
      drain,
      controlTransport,
      dispose,
    };
  } catch (error) {
    try {
      await dispose();
    } catch (cleanupError) {
      throw new ExperimentalStartupFailure(error, cleanupError, dispose);
    }
    throw error;
  }
}
