import { hasTransferLimits, isTransferRate, MAX_TRANSFER_RATE_BYTES, isServiceSettings, type TransferLimits, type ServiceSettings } from './contracts/service';
export { hasTransferLimits } from './contracts/service';
export type { ServiceSettings, TransferLimits } from './contracts/service';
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
  return { downloadDirectory: payload.downloadDirectory, publicTrackers: payload.publicTrackers, maxWorkingTrackers: payload.maxWorkingTrackers, autoResumeInterrupted: payload.autoResumeInterrupted, ...(hasTransferLimits(payload) ? { uploadLimitBytes: payload.uploadLimitBytes, downloadLimitBytes: payload.downloadLimitBytes } : {}) };
}

export async function updateServiceSettings(
  publicTrackers: string[],
  maxWorkingTrackers: number,
  autoResumeInterrupted: boolean,
  fetcher: Fetcher = apiFetch,
  limits?: TransferLimits,
): Promise<ServiceSettings> {
  if (limits && (!isTransferRate(limits.uploadLimitBytes) || !isTransferRate(limits.downloadLimitBytes))) throw new Error('Invalid transfer limits');
  const normalizedTrackers = preparePublicTrackers(publicTrackers).trackers;
  const response = await fetcher('/api/v1/settings', {
    method: 'PUT', headers: { 'content-type': 'application/json' }, body: JSON.stringify({ publicTrackers: normalizedTrackers, maxWorkingTrackers, autoResumeInterrupted, ...limits }),
  });
  if (!response.ok) {
    const payload: unknown = await response.json().catch(() => undefined);
    throw new Error(readErrorMessage(payload) ?? `Settings update failed: ${response.status}`);
  }
  const payload: unknown = await response.json();
  if (!isServiceSettings(payload)) throw new Error('Invalid service settings response');
  if (limits && !hasTransferLimits(payload)) throw new Error('Selected backend does not support transfer limits');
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

/** UI uses KiB/s, API uses whole bytes/s; zero is unlimited. */
export function parseRateKiB(value: string): number {
  const bytes = Number(value) * 1024;
  if (!/^(?:0|[1-9][0-9]*)(?:\.[0-9]+)?$/.test(value) || !isTransferRate(bytes)) {
    throw new Error(`Enter a rate from 0 to ${MAX_TRANSFER_RATE_BYTES / 1024} KiB/s in whole bytes`);
  }
  return bytes;
}
