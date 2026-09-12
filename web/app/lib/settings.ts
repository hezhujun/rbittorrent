export type ServiceSettings = {
  downloadDirectory: string;
  publicTrackers: string[];
  maxWorkingTrackers: number;
  autoResumeInterrupted: boolean;
};

type Fetcher = (input: RequestInfo | URL, init?: RequestInit) => Promise<Response>;

export type PreparedPublicTrackers = {
  trackers: string[];
  invalidCount: number;
};

export async function fetchServiceSettings(fetcher: Fetcher = fetch): Promise<ServiceSettings> {
  const response = await fetcher('/api/v1/settings', { cache: 'no-store' });
  if (!response.ok) throw new Error(`Settings request failed: ${response.status}`);
  const payload: unknown = await response.json();
  if (!isRecord(payload) || typeof payload.downloadDirectory !== 'string' || !payload.downloadDirectory ||
      !Array.isArray(payload.publicTrackers) || !payload.publicTrackers.every((item) => typeof item === 'string')) {
    throw new Error('Invalid service settings response');
  }
  if (typeof payload.autoResumeInterrupted !== 'boolean') {
    throw new Error('Invalid service settings response');
  }
  if (!isPositiveInteger(payload.maxWorkingTrackers)) throw new Error('Invalid service settings response');
  return { downloadDirectory: payload.downloadDirectory, publicTrackers: payload.publicTrackers, maxWorkingTrackers: payload.maxWorkingTrackers, autoResumeInterrupted: payload.autoResumeInterrupted };
}

export async function updateServiceSettings(
  publicTrackers: string[],
  maxWorkingTrackers: number,
  autoResumeInterrupted: boolean,
  fetcher: Fetcher = fetch,
): Promise<ServiceSettings> {
  const normalizedTrackers = preparePublicTrackers(publicTrackers).trackers;
  const response = await fetcher('/api/v1/settings', {
    method: 'PUT', headers: { 'content-type': 'application/json' }, body: JSON.stringify({ publicTrackers: normalizedTrackers, maxWorkingTrackers, autoResumeInterrupted }),
  });
  if (!response.ok) {
    const payload: unknown = await response.json().catch(() => undefined);
    throw new Error(readErrorMessage(payload) ?? `Settings update failed: ${response.status}`);
  }
  const payload: unknown = await response.json();
  if (!isRecord(payload) || typeof payload.downloadDirectory !== 'string' ||
      !Array.isArray(payload.publicTrackers) || !payload.publicTrackers.every((item) => typeof item === 'string')) {
    throw new Error('Invalid service settings response');
  }
  if (typeof payload.autoResumeInterrupted !== 'boolean') throw new Error('Invalid service settings response');
  if (!isPositiveInteger(payload.maxWorkingTrackers)) throw new Error('Invalid service settings response');
  return payload as ServiceSettings;
}

export function normalizePublicTrackers(trackers: string[]): string[] {
  return preparePublicTrackers(trackers).trackers;
}

export function preparePublicTrackers(trackers: string[]): PreparedPublicTrackers {
  const normalized = trackers.map((tracker) => tracker.trim()).filter(Boolean);
  const valid = normalized.filter(isSupportedPublicTracker);
  const unique = [...new Set(valid)];
  return {
    trackers: unique,
    invalidCount: normalized.length - valid.length,
  };
}

function isSupportedPublicTracker(candidate: string): boolean {
  try {
    const url = new URL(candidate);
    if (url.hostname === '' || url.username !== '' || url.password !== '' || url.hash !== '') {
      return false;
    }
    return ['http:', 'https:', 'ws:', 'wss:'].includes(url.protocol) || (url.protocol === 'udp:' && url.port !== '');
  } catch {
    return false;
  }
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

function isPositiveInteger(value: unknown): value is number {
  return typeof value === 'number' && Number.isInteger(value) && value > 0;
}
