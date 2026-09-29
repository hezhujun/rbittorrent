import { apiFetch, type Fetcher } from './auth';

import { isTrafficTotals, type TrafficTotals } from './contracts/service';
export type { TrafficTotals } from './contracts/service';

export async function fetchTraffic(signal?: AbortSignal, fetcher: Fetcher = apiFetch): Promise<TrafficTotals> {
  const response = await fetcher('/api/v1/traffic', { signal });
  if (!response.ok) throw new Error('Traffic unavailable');
  const value: unknown = await response.json();
  if (!isTrafficTotals(value)) {
    throw new Error('Invalid traffic counters');
  }
  return { downloadedBytes: value.downloadedBytes, uploadedBytes: value.uploadedBytes };
}
