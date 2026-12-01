import {
  NativeProcessBackend,
  type NativeBackendOptions,
} from './native-process-backend.js';

/** Node bytes with the same native control, containment and cleanup machinery. */
export function createNodeReferenceBackend(
  options: Omit<NativeBackendOptions, 'bytePath'>,
): NativeProcessBackend {
  return new NativeProcessBackend({ ...options, bytePath: 'node-reference' });
}
