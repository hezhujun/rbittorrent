type Fetcher = (input: RequestInfo | URL, init?: RequestInit) => Promise<Response>;

export async function restartAllTorrents(fetcher: Fetcher = fetch): Promise<void> {
  const response = await fetcher('/api/v1/torrents/restart', {
    method: 'POST',
    headers: { accept: 'application/json', 'content-type': 'application/json' },
  });
  if (response.ok) return;

  const payload: unknown = await response.json().catch(() => undefined);
  throw new Error(readErrorMessage(payload) ?? `Could not restart torrents (${response.status})`);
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
