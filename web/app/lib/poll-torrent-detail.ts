import { watchRequest } from './watch-request';

export function pollTorrentDetail<T>(
  fetch: (signal: AbortSignal) => Promise<T>,
  receive: (value: T) => void,
  failed: (error: unknown) => void,
): () => void {
  return watchRequest(fetch, receive, failed, {
    initialDelay: 1000, successDelay: 1000, failureDelay: 1000,
  });
}
