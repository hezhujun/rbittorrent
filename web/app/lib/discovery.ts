import { record, validId, hash, isCollectorOptions, parseDiscoverySnapshot, parseDiscoveryDetail, type DiscoveryItem, type DiscoverySnapshot, type DiscoveryDetail, type CollectorOptions } from './contracts/discovery';
export type { DiscoveryItem, DiscoveryPage, BootstrapOutcome, BootstrapDiagnostics, DiscoveryStatus, DiscoverySnapshot, DiscoveryDetail, CollectorOptions } from './contracts/discovery';
import { apiFetch, type Fetcher } from './auth';
import { parseTrackerStats, type TrackerStats } from './contracts/discovery';
export type { TrackerStats } from './contracts/discovery';
export async function fetchDiscoveryTrackerStats(id: string, fetcher: Fetcher = apiFetch, signal?: AbortSignal): Promise<TrackerStats> {
  if (!validId(id)) throw new Error('Invalid discovery ID');
  return parseTrackerStats(await request(`/api/v1/discovery/${encodeURIComponent(id)}/tracker-stats`, fetcher, { signal }));
}
export function discoveryMagnetLink(item: DiscoveryItem): string | undefined {
  const topics: string[] = [];
  if (item.v1Hash !== null && hash(item.v1Hash, 40)) topics.push(`urn:btih:${item.v1Hash}`);
  if (item.v2Hash !== null && hash(item.v2Hash, 64)) topics.push(`urn:btmh:1220${item.v2Hash}`);
  if (topics.length === 0) return undefined;
  const query = topics.map(topic => `xt=${topic}`);
  if (item.name !== null && item.name.length > 0) query.push(`dn=${encodeURIComponent(item.name)}`);
  return `magnet:?${query.join('&')}`;
}
async function request(url: string, fetcher: Fetcher, init?: RequestInit): Promise<unknown> {
  const response = await fetcher(url, { ...init, signal: init?.signal ? AbortSignal.any([init.signal, AbortSignal.timeout(12_000)]) : AbortSignal.timeout(12_000) });
  const value: unknown = response.status === 204 ? undefined : await response.json().catch(() => undefined);
  if (!response.ok) {
    throw new Error(record(value) && record(value.error) && typeof value.error.message === 'string' ? value.error.message : `Discovery request failed (${response.status})`);
  }
  return value;
}
export async function fetchDiscovery(q: string, offset: number, fetcher: Fetcher = apiFetch, signal?: AbortSignal): Promise<DiscoverySnapshot> {
  const results = await Promise.allSettled([
    request(`/api/v1/discovery?q=${encodeURIComponent(q.trim())}&offset=${offset}`, fetcher, { signal }),
    request('/api/v1/discovery/status', fetcher, { signal }),
  ]);
  for (const result of results) if (result.status === 'rejected') throw result.reason;
  const page = (results[0] as PromiseFulfilledResult<unknown>).value;
  const status = (results[1] as PromiseFulfilledResult<unknown>).value;
  return parseDiscoverySnapshot(page, status);
}
export async function fetchDiscoveryDetail(id: string, offset: number, fetcher: Fetcher = apiFetch): Promise<DiscoveryDetail> {
  if (!validId(id)) throw new Error('Invalid discovery ID');
  const value = await request(`/api/v1/discovery/${encodeURIComponent(id)}?file_offset=${offset}`, fetcher);
  return parseDiscoveryDetail(value, id);
}
export async function updateDiscovery(enabled: boolean, fetcher: Fetcher = apiFetch): Promise<void> {
  await request('/api/v1/discovery/status', fetcher, { method: 'PUT', headers: { 'content-type': 'application/json' }, body: JSON.stringify({ enabled }) });
}
export async function fetchCollectorOptions(fetcher: Fetcher = apiFetch, signal?: AbortSignal): Promise<CollectorOptions> {
  const value = await request('/api/v1/settings/collector', fetcher, { signal });
  if (!isCollectorOptions(value)) throw new Error('Invalid collector options');
  return value;
}
export async function updateCollectorOptions(options: CollectorOptions, fetcher: Fetcher = apiFetch): Promise<void> {
  if (!isCollectorOptions(options)) throw new Error('Invalid collector options');
  await request('/api/v1/settings/collector', fetcher, { method: 'PUT', headers: { 'content-type': 'application/json' }, body: JSON.stringify(options) });
}
export async function downloadDiscovery(id: string, fetcher: Fetcher = apiFetch): Promise<string> {
  if (!validId(id)) throw new Error('Invalid discovery ID');
  const value = await request(`/api/v1/discovery/${encodeURIComponent(id)}/download`, fetcher, { method: 'POST', headers: { 'content-type': 'application/json' }, body: '{}' });
  if (!record(value) || typeof value.id !== 'string' || !value.id) throw new Error('Invalid discovery download response');
  return value.id;
}

export async function addDhtNode(address: string, fetcher: Fetcher = apiFetch): Promise<{ address: string; nodeId: string }> {
  const normalized = address.trim();
  if (!normalized || normalized.length > 320) throw new Error('Enter a DHT node address and UDP port (up to 320 characters)');
  const value = await request('/api/v1/dht/nodes', fetcher, { method: 'POST', headers: { 'content-type': 'application/json' }, body: JSON.stringify({ address: normalized }) });
  if (!record(value) || typeof value.address !== 'string' || !value.address || !hash(value.nodeId, 40)) throw new Error('Invalid DHT node response');
  return { address: value.address, nodeId: value.nodeId };
}
