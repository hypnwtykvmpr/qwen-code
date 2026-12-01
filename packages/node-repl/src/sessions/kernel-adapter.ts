import {
  NodeReplKernelManager,
  type KernelCleanupState,
  type KernelManagerOptions,
  type NodeReplExecOutcome,
  type NodeReplExecRequest,
} from '../kernel-manager.js';
import type { ResourceUsage } from '../io/types.js';

export type { KernelCleanupState } from '../kernel-manager.js';

export interface KernelExecution {
  completion: Promise<NodeReplExecOutcome>;
  cancel(): void;
}

export interface KernelControlResult {
  /** Manager generation, not the registry's logical session generation. */
  generation: number;
  cleanup: KernelCleanupState;
}

/** Registry fencing/admission stays outside this owned-kernel control adapter. */
export class KernelAdapter {
  readonly manager: NodeReplKernelManager;
  private readonly executions = new Set<AbortController>();
  private resetting: Promise<KernelControlResult> | undefined;
  private closing: Promise<KernelControlResult> | undefined;

  constructor(options: KernelManagerOptions) {
    this.manager = new NodeReplKernelManager(options);
  }

  start(request: NodeReplExecRequest): KernelExecution {
    if (this.closing) throw new Error('Kernel adapter is closed.');
    if (this.resetting) throw new Error('Kernel adapter is resetting.');
    const controller = new AbortController();
    const cancel = () => controller.abort();
    request.signal?.addEventListener('abort', cancel, { once: true });
    if (request.signal?.aborted) cancel();
    this.executions.add(controller);
    const completion = this.manager
      .exec({ ...request, signal: controller.signal })
      .finally(() => {
        request.signal?.removeEventListener('abort', cancel);
        this.executions.delete(controller);
      });
    return { completion, cancel };
  }

  getGeneration(): number {
    return this.manager.getGeneration();
  }

  getCleanupState(): KernelCleanupState {
    return this.manager.getCleanupState();
  }

  /** Fresh copy of the last valid usage for the current owned kernel. */
  usage(): ResourceUsage | null {
    if (this.closing || this.resetting) return null;
    return this.manager.currentUsage();
  }

  reconcileCleanup(): KernelCleanupState {
    return this.manager.reconcileCleanup();
  }

  reset(): Promise<KernelControlResult> {
    if (this.closing)
      return Promise.reject(new Error('Kernel adapter is closed.'));
    if (this.resetting) return this.resetting;
    for (const execution of this.executions) execution.abort();
    this.resetting = this.manager
      .reset()
      .then(() => this.controlResult())
      .finally(() => {
        this.resetting = undefined;
      });
    return this.resetting;
  }

  close(): Promise<KernelControlResult> {
    if (this.closing) return this.closing;
    for (const execution of this.executions) execution.abort();
    this.closing = this.manager.dispose().then(() => this.controlResult());
    return this.closing;
  }

  private controlResult(): KernelControlResult {
    return {
      generation: this.getGeneration(),
      cleanup: this.getCleanupState(),
    };
  }
}
