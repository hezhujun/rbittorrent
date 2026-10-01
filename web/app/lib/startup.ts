import { apiFetch, type Fetcher } from './auth';
import { isStartupStatus, type StartupStatus } from './contracts/startup';
import { watchRequest } from './watch-request';
export type { StartupStatus } from './contracts/startup';

// null means an older backend explicitly returned 404; undefined means unknown.
export type StartupState = { snapshot?: StartupStatus | null; unavailable: boolean };
export const initialStartupState: StartupState = { unavailable: false };

export async function fetchStartup(fetcher: Fetcher = apiFetch, signal?: AbortSignal): Promise<StartupStatus | null> {
  const response = await fetcher('/api/v1/startup', {
    cache: 'no-store', headers: { accept: 'application/json' },
    signal: signal ? AbortSignal.any([signal, AbortSignal.timeout(8000)]) : AbortSignal.timeout(8000),
  });
  if (response.status === 404) return null;
  if (!response.ok) throw new Error(`Startup status request failed: ${response.status}`);
  const body: unknown = await response.json();
  if (!isStartupStatus(body)) throw new Error('Invalid startup status response');
  return body;
}

export function watchStartup(receive: (state: StartupState) => void, fetcher: Fetcher = apiFetch): () => void {
  let snapshot: StartupStatus | null | undefined;
  return watchRequest(signal => fetchStartup(fetcher, signal), value => {
    snapshot = value;
    receive({ snapshot, unavailable: false });
  }, () => receive({ snapshot, unavailable: true }), {
    successDelay: value => value?.phase === 'recovering' ? 1000 : 5000,
    failureDelay: 1000,
  });
}

export function startupBlocksMutations(state: StartupState): boolean {
  return state.unavailable || state.snapshot === undefined
    || state.snapshot !== null && state.snapshot.phase !== 'ready';
}

export function taskRecovery(state: StartupState, taskId: string): 'current' | 'queued' | undefined {
  if (state.snapshot?.phase !== 'recovering') return undefined;
  if (state.snapshot.currentTaskId === taskId) return 'current';
  if (state.snapshot.queuedTaskIds.includes(taskId)) return 'queued';
  return undefined;
}

export function hasRecoveryTasks(state: StartupState): boolean {
  return state.snapshot?.phase === 'recovering'
    && (state.snapshot.currentTaskId !== null || state.snapshot.queuedTaskIds.length > 0);
}
