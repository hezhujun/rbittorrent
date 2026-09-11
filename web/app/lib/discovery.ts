type Fetcher = (input: RequestInfo | URL, init?: RequestInit) => Promise<Response>;
export type DiscoveryItem = {
  id: string; name: string | null; totalBytes: number | null; fileCount: number;
  firstSeen: number; lastSeen: number; observations: number; source: 'get_peers' | 'announce_peer';
  status: 'pending' | 'fetching' | 'ready' | 'retry_wait'; attempts: number; nextRetryAt: number; error: string | null;
};
export type DiscoveryPage = { items: DiscoveryItem[]; total: number; offset: number };
export type BootstrapOutcome = 'not_started' | 'running' | 'succeeded' | 'failed' | 'timed_out';
export type BootstrapDiagnostics = { outcome: BootstrapOutcome; steps: { stage: 'dns' | 'entry_query' | 'lookup'; endpoint: string | null; outcome: BootstrapOutcome; elapsedMs: number; error: string | null }[] };
export type DiscoveryStatus = { enabled: boolean; udpAddress: string; goodNodes: number; lastRoutingResponseAt: number | null; bootstrap: BootstrapDiagnostics; active: number; dropped: number; error: string | null };
export type DiscoverySnapshot = { page: DiscoveryPage; status: DiscoveryStatus };
export type DiscoveryDetail = { torrent: DiscoveryItem; files: { path: string; length: number }[]; fileOffset: number };
const record = (value: unknown): value is Record<string, unknown> => typeof value === 'object' && value !== null;
const integer = (value: unknown): value is number => typeof value === 'number' && Number.isSafeInteger(value) && value >= 0;
const optionalText = (value: unknown) => value === null || typeof value === 'string';
const validId = (value: unknown): value is string => typeof value === 'string' && /^[a-f0-9]{40}$/.test(value);
function isBootstrap(value: unknown): value is BootstrapDiagnostics {
  const outcome = (value: unknown) => typeof value === 'string' && ['not_started', 'running', 'succeeded', 'failed', 'timed_out'].includes(value);
  return record(value) && outcome(value.outcome) && Array.isArray(value.steps) && value.steps.every(step =>
    record(step) && typeof step.stage === 'string' && ['dns', 'entry_query', 'lookup'].includes(step.stage)
    && optionalText(step.endpoint) && outcome(step.outcome) && integer(step.elapsedMs) && optionalText(step.error));
}
function isItem(value: unknown): value is DiscoveryItem {
  return record(value) && validId(value.id) && optionalText(value.name) && optionalText(value.error)
    && (value.totalBytes === null || integer(value.totalBytes))
    && ['fileCount', 'firstSeen', 'lastSeen', 'observations', 'attempts', 'nextRetryAt'].every(key => integer(value[key]))
    && ['get_peers', 'announce_peer'].includes(String(value.source))
    && ['pending', 'fetching', 'ready', 'retry_wait'].includes(String(value.status))
    && (value.status !== 'ready' || (typeof value.name === 'string' && integer(value.totalBytes)));
}
async function request(url: string, fetcher: Fetcher, init?: RequestInit): Promise<unknown> {
  const response = await fetcher(url, { signal: AbortSignal.timeout(12_000), ...init });
  const value: unknown = response.status === 204 ? undefined : await response.json().catch(() => undefined);
  if (!response.ok) {
    throw new Error(record(value) && record(value.error) && typeof value.error.message === 'string' ? value.error.message : `Discovery request failed (${response.status})`);
  }
  return value;
}
export async function fetchDiscovery(q: string, offset: number, fetcher: Fetcher = fetch): Promise<DiscoverySnapshot> {
  const results = await Promise.allSettled([
    request(`/api/v1/discovery?q=${encodeURIComponent(q.trim())}&offset=${offset}`, fetcher),
    request('/api/v1/discovery/status', fetcher),
  ]);
  for (const result of results) if (result.status === 'rejected') throw result.reason;
  const page = (results[0] as PromiseFulfilledResult<unknown>).value;
  const status = (results[1] as PromiseFulfilledResult<unknown>).value;
  if (!record(page) || !Array.isArray(page.items) || !page.items.every(isItem) || !integer(page.total) || !integer(page.offset)
    || !record(status) || typeof status.enabled !== 'boolean' || typeof status.udpAddress !== 'string' || !integer(status.active) || !integer(status.dropped) || !optionalText(status.error) || !integer(status.goodNodes) || !(status.lastRoutingResponseAt === null || integer(status.lastRoutingResponseAt)) || !isBootstrap(status.bootstrap)) {
    throw new Error('Invalid discovery response');
  }
  return { page: page as DiscoveryPage, status: status as DiscoveryStatus };
}
export async function fetchDiscoveryDetail(id: string, offset: number, fetcher: Fetcher = fetch): Promise<DiscoveryDetail> {
  if (!validId(id)) throw new Error('Invalid discovery ID');
  const value = await request(`/api/v1/discovery/${encodeURIComponent(id)}?file_offset=${offset}`, fetcher);
  if (!record(value) || !isItem(value.torrent) || value.torrent.id !== id || !integer(value.fileOffset) || !Array.isArray(value.files)
    || !value.files.every(file => record(file) && typeof file.path === 'string' && integer(file.length))) throw new Error('Invalid discovery detail');
  return value as DiscoveryDetail;
}
export async function updateDiscovery(enabled: boolean, fetcher: Fetcher = fetch): Promise<void> {
  await request('/api/v1/discovery/status', fetcher, { method: 'PUT', headers: { 'content-type': 'application/json' }, body: JSON.stringify({ enabled }) });
}
export async function downloadDiscovery(id: string, fetcher: Fetcher = fetch): Promise<string> {
  if (!validId(id)) throw new Error('Invalid discovery ID');
  const value = await request(`/api/v1/discovery/${encodeURIComponent(id)}/download`, fetcher, { method: 'POST', headers: { 'content-type': 'application/json' }, body: '{}' });
  if (!record(value) || typeof value.id !== 'string' || !value.id) throw new Error('Invalid discovery download response');
  return value.id;
}

export async function addDhtNode(address: string, fetcher: Fetcher = fetch): Promise<{ address: string; nodeId: string }> {
  const normalized = address.trim();
  if (!normalized || normalized.length > 320) throw new Error('Enter a DHT node address and UDP port (up to 320 characters)');
  const value = await request('/api/v1/discovery/nodes', fetcher, { method: 'POST', headers: { 'content-type': 'application/json' }, body: JSON.stringify({ address: normalized }) });
  if (!record(value) || typeof value.address !== 'string' || !value.address || !validId(value.nodeId)) throw new Error('Invalid DHT node response');
  return { address: value.address, nodeId: value.nodeId };
}
