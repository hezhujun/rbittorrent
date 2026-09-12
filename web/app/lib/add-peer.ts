type Fetcher = (input: RequestInfo | URL, init?: RequestInit) => Promise<Response>;

export async function addTorrentPeer(
  taskId: string,
  peer: string,
  fetcher: Fetcher = fetch,
): Promise<void> {
  if (!taskId) throw new Error('Torrent task id is required');
  const normalizedPeer = peer.trim();
  if (!normalizedPeer) throw new Error('Peer endpoint is required');

  const response = await fetcher(`/api/v1/torrents/${encodeURIComponent(taskId)}/peers`, {
    method: 'POST',
    headers: { accept: 'application/json', 'content-type': 'application/json' },
    body: JSON.stringify({ peer: normalizedPeer }),
  });
  if (response.ok) return;

  const payload: unknown = await response.json().catch(() => undefined);
  throw new Error(readErrorMessage(payload) ?? `Could not add peer (${response.status})`);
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
