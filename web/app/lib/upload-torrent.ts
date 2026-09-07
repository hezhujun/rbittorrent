const maxTorrentFileBytes = 4 * 1024 * 1024;

type Fetcher = (input: RequestInfo | URL, init?: RequestInit) => Promise<Response>;

export async function uploadTorrent(file: File, fetcher: Fetcher = fetch): Promise<string> {
  validateTorrentFile(file);

  const response = await fetcher('/api/v1/torrents/upload', {
    method: 'POST',
    headers: { accept: 'application/json', 'content-type': 'application/x-bittorrent' },
    body: file,
  });
  const payload: unknown = await response.json().catch(() => undefined);
  if (!response.ok) {
    throw new Error(readErrorMessage(payload) ?? `Could not upload torrent (${response.status})`);
  }
  if (!isRecord(payload) || typeof payload.id !== 'string' || !payload.id) {
    throw new Error('Invalid upload torrent response');
  }
  return payload.id;
}

export function validateTorrentFile(file: File): void {
  if (!file.name.toLowerCase().endsWith('.torrent')) throw new Error('Choose a .torrent file');
  if (file.size === 0) throw new Error('Torrent file must not be empty');
  if (file.size > maxTorrentFileBytes) throw new Error('Torrent file must be 4 MiB or smaller');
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
