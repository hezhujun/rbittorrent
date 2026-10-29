export type DiscoveryItem = {
  id: string; name: string | null; totalBytes: number | null; fileCount: number;
  version: 'unknown' | 'v1' | 'v2' | 'hybrid'; v1Hash: string | null; v2Hash: string | null;
  firstSeen: number; lastSeen: number; observations: number; source: 'get_peers' | 'announce_peer' | 'lsd';
  status: 'pending' | 'fetching' | 'ready' | 'retry_wait'; attempts: number; nextRetryAt: number; error: string | null;
};
export type DiscoveryPage = { items: DiscoveryItem[]; total: number; offset: number };
export type BootstrapOutcome = 'not_started' | 'running' | 'succeeded' | 'failed' | 'timed_out';
export type BootstrapDiagnostics = { outcome: BootstrapOutcome; steps: { stage: 'dns' | 'entry_query' | 'lookup'; endpoint: string | null; outcome: BootstrapOutcome; elapsedMs: number; error: string | null }[] };
export type DiscoveryStatus = { enabled: boolean; udpAddress: string; goodNodes: number; lastRoutingResponseAt: number | null; bootstrap: BootstrapDiagnostics; active: number; dropped: number; error: string | null };
export type DiscoverySnapshot = { page: DiscoveryPage; status: DiscoveryStatus };
export type DiscoveryDetail = { torrent: DiscoveryItem; files: { path: string; length: number }[]; fileOffset: number };
export type TrackerStats = {
  seeders: number | null; leechers: number | null; source: string | null;
  checkedAt: number | null; retryAt: number | null;
  status: 'ok' | 'unknown' | 'disabled' | 'private' | 'metadata_unavailable' | 'no_trackers' | 'busy';
};
export function parseTrackerStats(value: unknown): TrackerStats {
  const count = (value: unknown) => integer(value) && value <= 4294967295;
  if (!record(value)
    || !['ok', 'unknown', 'disabled', 'private', 'metadata_unavailable', 'no_trackers', 'busy'].includes(String(value.status))
    || !(value.seeders === null || count(value.seeders)) || !(value.leechers === null || count(value.leechers))
    || !optionalText(value.source) || !(value.checkedAt === null || integer(value.checkedAt))
    || !(value.retryAt === null || integer(value.retryAt))
    || (value.status === 'ok' ? !count(value.seeders) || typeof value.source !== 'string' || !value.source || !integer(value.checkedAt) || !integer(value.retryAt)
      : value.seeders !== null || value.leechers !== null || value.source !== null)) {
    throw new Error('Invalid Tracker statistics');
  }
  return value as TrackerStats;
}
export const record = (value: unknown): value is Record<string, unknown> => typeof value === 'object' && value !== null;
const integer = (value: unknown): value is number => typeof value === 'number' && Number.isSafeInteger(value) && value >= 0;
const optionalText = (value: unknown) => value === null || typeof value === 'string';
export const validId = (value: unknown): value is string => typeof value === 'string' && /^(?:[a-f0-9]{40}|[a-f0-9]{64})$/.test(value);
export const hash = (value: unknown, length: number): value is string => typeof value === 'string' && value.length === length && /^[a-f0-9]+$/.test(value);
function isBootstrap(value: unknown): value is BootstrapDiagnostics {
  const outcome = (value: unknown) => typeof value === 'string' && ['not_started', 'running', 'succeeded', 'failed', 'timed_out'].includes(value);
  return record(value) && outcome(value.outcome) && Array.isArray(value.steps) && value.steps.every(step =>
    record(step) && typeof step.stage === 'string' && ['dns', 'entry_query', 'lookup'].includes(step.stage)
    && optionalText(step.endpoint) && outcome(step.outcome) && integer(step.elapsedMs) && optionalText(step.error));
}
function isItem(value: unknown): value is DiscoveryItem {
  return record(value) && validId(value.id) && optionalText(value.name) && optionalText(value.error)
    && ['unknown', 'v1', 'v2', 'hybrid'].includes(String(value.version))
    && (value.v1Hash === null || hash(value.v1Hash, 40)) && (value.v2Hash === null || hash(value.v2Hash, 64))
    && (value.version !== 'v1' || value.v1Hash === value.id)
    && (value.version !== 'v2' || (value.v2Hash === value.id && value.v1Hash === null))
    && (value.version !== 'hybrid' || (value.v1Hash === value.id && hash(value.v2Hash, 64)))
    && (value.totalBytes === null || integer(value.totalBytes))
    && ['fileCount', 'firstSeen', 'lastSeen', 'observations', 'attempts', 'nextRetryAt'].every(key => integer(value[key]))
    && ['get_peers', 'announce_peer', 'lsd'].includes(String(value.source))
    && ['pending', 'fetching', 'ready', 'retry_wait'].includes(String(value.status))
    && (value.status !== 'ready' || (typeof value.name === 'string' && integer(value.totalBytes)));
}

export type CollectorOptions = { dhtSniff: boolean; metadataFetch: boolean; lsd: boolean; pex: boolean; publicTracker: boolean; maxMetadataBytes: number; metadataStorageBytes: number | null; failedRetentionDays: number | null };
const optionKeys = ['dhtSniff', 'metadataFetch', 'lsd', 'pex', 'publicTracker'] as const;
export function isCollectorOptions(value: unknown): value is CollectorOptions {
  return record(value) && optionKeys.every(key => typeof value[key] === 'boolean')
    && integer(value.maxMetadataBytes) && value.maxMetadataBytes > 0 && value.maxMetadataBytes <= 268435456
    && (value.metadataStorageBytes === null || (integer(value.metadataStorageBytes) && value.metadataStorageBytes > 0))
    && (value.failedRetentionDays === null || (integer(value.failedRetentionDays) && value.failedRetentionDays > 0 && value.failedRetentionDays <= 4294967295));
}
export function parseDiscoverySnapshot(page: unknown, status: unknown): DiscoverySnapshot {
  if (!record(page) || !Array.isArray(page.items) || !page.items.every(isItem) || !integer(page.total) || !integer(page.offset)
    || !record(status) || typeof status.enabled !== 'boolean' || typeof status.udpAddress !== 'string' || !integer(status.active) || !integer(status.dropped) || !optionalText(status.error) || !integer(status.goodNodes) || !(status.lastRoutingResponseAt === null || integer(status.lastRoutingResponseAt)) || !isBootstrap(status.bootstrap)) {
    throw new Error('Invalid discovery response');
  }
  return { page: page as DiscoveryPage, status: status as DiscoveryStatus };
}
export function parseDiscoveryDetail(value: unknown, id: string): DiscoveryDetail {
  if (!record(value) || !isItem(value.torrent) || ![value.torrent.id, value.torrent.v1Hash, value.torrent.v2Hash, value.torrent.v2Hash?.slice(0, 40)].includes(id) || !integer(value.fileOffset) || !Array.isArray(value.files)
    || !value.files.every(file => record(file) && typeof file.path === 'string' && integer(file.length))) throw new Error('Invalid discovery detail');
  return value as DiscoveryDetail;
}
