type Fetcher = (input: RequestInfo | URL, init?: RequestInit) => Promise<Response>;

export async function restartTorrent(taskId: string, fetcher: Fetcher = fetch): Promise<void> {
  if (!taskId) throw new Error('Torrent task id is required');
  const response = await fetcher(`/api/v1/torrents/${encodeURIComponent(taskId)}/restart`, {
    method: 'POST',
    headers: { accept: 'application/json', 'content-type': 'application/json' },
  });
  if (response.ok) return;
  const payload: unknown = await response.json().catch(() => undefined);
  const message = isRecord(payload) && isRecord(payload.error) && typeof payload.error.message === 'string'
    ? payload.error.message
    : undefined;
  throw new Error(message || `Could not restart torrent (${response.status})`);
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null;
}
