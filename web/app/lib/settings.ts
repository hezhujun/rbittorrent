import { isServiceSettings, type ServiceSettings } from './contracts/service';
export type { ServiceSettings } from './contracts/service';
import { apiFetch, type Fetcher } from './auth';

export type PreparedPublicTrackers = {
  trackers: string[];
  invalidCount: number;
};

export async function fetchServiceSettings(fetcher: Fetcher = apiFetch, signal?: AbortSignal): Promise<ServiceSettings> {
  const response = await fetcher('/api/v1/settings', { cache: 'no-store', ...(signal ? { signal } : {}) });
  if (!response.ok) throw new Error(`Settings request failed: ${response.status}`);
  const payload: unknown = await response.json();
  if (!isServiceSettings(payload, true)) throw new Error('Invalid service settings response');
  return { downloadDirectory: payload.downloadDirectory, publicTrackers: payload.publicTrackers, maxWorkingTrackers: payload.maxWorkingTrackers, autoResumeInterrupted: payload.autoResumeInterrupted };
}

export async function updateServiceSettings(
  publicTrackers: string[],
  maxWorkingTrackers: number,
  autoResumeInterrupted: boolean,
  fetcher: Fetcher = apiFetch,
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
  if (!isServiceSettings(payload)) throw new Error('Invalid service settings response');
  return payload;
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
