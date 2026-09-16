import { apiFetch, type Fetcher } from './auth';

export type TrafficTotals = { downloadedBytes: number; uploadedBytes: number };

export async function fetchTraffic(signal?: AbortSignal, fetcher: Fetcher = apiFetch): Promise<TrafficTotals> {
  const response = await fetcher('/api/v1/traffic', { signal });
  if (!response.ok) throw new Error('Traffic unavailable');
  const value: unknown = await response.json();
  if (typeof value !== 'object' || value === null
    || !('downloadedBytes' in value) || !('uploadedBytes' in value)
    || typeof value.downloadedBytes !== 'number' || typeof value.uploadedBytes !== 'number'
    || !Number.isFinite(value.downloadedBytes) || !Number.isFinite(value.uploadedBytes)
    || value.downloadedBytes < 0 || value.uploadedBytes < 0) {
    throw new Error('Invalid traffic counters');
  }
  return { downloadedBytes: value.downloadedBytes, uploadedBytes: value.uploadedBytes };
}
