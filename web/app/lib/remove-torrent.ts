import { apiFetch, type Fetcher } from './auth';

export async function removeTorrent(taskId: string, fetcher: Fetcher = apiFetch, deleteFiles = false): Promise<void> {
  const response = await fetcher(`/api/v1/torrents/${encodeURIComponent(taskId)}${deleteFiles ? '?deleteFiles=true' : ''}`, {
    method: 'DELETE',
    headers: { accept: 'application/json' },
  });
  if (response.ok) return;

  const payload: unknown = await response.json().catch(() => undefined);
  throw new Error(readErrorMessage(payload) ?? `Could not remove task (${response.status})`);
}

function readErrorMessage(value: unknown): string | undefined {
  if (!isRecord(value) || !isRecord(value.error)) return undefined;
  return typeof value.error.message === 'string' && value.error.message
    ? value.error.message
    : undefined;
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null;
}
