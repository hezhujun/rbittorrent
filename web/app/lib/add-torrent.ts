type Fetcher = (input: RequestInfo | URL, init?: RequestInit) => Promise<Response>;

export async function addTorrent(source: string, fetcher: Fetcher = fetch): Promise<string> {
  const normalizedSource = source.trim();
  if (!hasTorrentSource(source)) throw new Error('Enter a torrent source');

  const response = await fetcher('/api/v1/torrents', {
    method: 'POST',
    headers: { accept: 'application/json', 'content-type': 'application/json' },
    body: JSON.stringify({ source: normalizedSource }),
  });
  const payload: unknown = await response.json().catch(() => undefined);

  if (!response.ok) {
    throw new Error(readErrorMessage(payload) ?? `Could not add torrent (${response.status})`);
  }
  if (!isRecord(payload) || typeof payload.id !== 'string' || !payload.id) {
    throw new Error('Invalid add torrent response');
  }
  return payload.id;
}

export function hasTorrentSource(source: string): boolean {
  return source.trim().length > 0;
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
