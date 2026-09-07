export type ServiceSettings = { downloadDirectory: string };

type Fetcher = (input: RequestInfo | URL, init?: RequestInit) => Promise<Response>;

export async function fetchServiceSettings(fetcher: Fetcher = fetch): Promise<ServiceSettings> {
  const response = await fetcher('/api/v1/settings', { cache: 'no-store' });
  if (!response.ok) throw new Error(`Settings request failed: ${response.status}`);
  const payload: unknown = await response.json();
  if (!isRecord(payload) || typeof payload.downloadDirectory !== 'string' || !payload.downloadDirectory) {
    throw new Error('Invalid service settings response');
  }
  return { downloadDirectory: payload.downloadDirectory };
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null;
}
