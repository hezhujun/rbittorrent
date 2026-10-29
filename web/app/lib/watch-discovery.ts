import { watchRequest } from './watch-request';

// Submitted searches stay fixed; only the unfiltered first page repeats.
const DISCOVERY_REFRESH_MS = 30_000;
export function watchDiscovery<T>(
  load: (signal: AbortSignal) => Promise<T>,
  receive: (value: T) => void,
  failed: (error: unknown) => void,
  { delay = 0, repeat = false }: { delay?: number; repeat?: boolean } = {},
): () => void {
  return watchRequest(load, receive, failed, {
    initialDelay: delay,
    successDelay: repeat ? DISCOVERY_REFRESH_MS : null,
    failureDelay: repeat ? DISCOVERY_REFRESH_MS : null,
  });
}
