export type ServiceSettings = { downloadDirectory: string; publicTrackers: string[] };

type Fetcher = (input: RequestInfo | URL, init?: RequestInit) => Promise<Response>;

export async function fetchServiceSettings(fetcher: Fetcher = fetch): Promise<ServiceSettings> {
  const response = await fetcher('/api/v1/settings', { cache: 'no-store' });
  if (!response.ok) throw new Error(`Settings request failed: ${response.status}`);
  const payload: unknown = await response.json();
  if (!isRecord(payload) || typeof payload.downloadDirectory !== 'string' || !payload.downloadDirectory ||
      !Array.isArray(payload.publicTrackers) || !payload.publicTrackers.every((item) => typeof item === 'string')) {
    throw new Error('Invalid service settings response');
  }
  return { downloadDirectory: payload.downloadDirectory, publicTrackers: payload.publicTrackers };
}

export async function updateServiceSettings(publicTrackers: string[], fetcher: Fetcher = fetch): Promise<ServiceSettings> {
  const response = await fetcher('/api/v1/settings', {
    method: 'PUT', headers: { 'content-type': 'application/json' }, body: JSON.stringify({ publicTrackers }),
  });
  if (!response.ok) throw new Error(`Settings update failed: ${response.status}`);
  const payload: unknown = await response.json();
  if (!isRecord(payload) || typeof payload.downloadDirectory !== 'string' ||
      !Array.isArray(payload.publicTrackers) || !payload.publicTrackers.every((item) => typeof item === 'string')) {
    throw new Error('Invalid service settings response');
  }
  return payload as ServiceSettings;
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null;
}
