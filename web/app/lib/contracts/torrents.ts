import { isTorrentPeer, type TorrentPeer } from './peers';

export const torrentStatuses = [
  'resolving_metadata',
  'waiting_for_retry',
  'running',
  'stopping',
  'stopped',
  'completed',
  'failed',
] as const;

export type TorrentStatus = (typeof torrentStatuses)[number];

export type TorrentSummary = {
  id: string;
  name: string;
  status: TorrentStatus;
  totalBytes: number;
  downloadedBytes: number;
  uploadedBytes: number;
  leftBytes: number;
  downloadBytesPerSecond: number;
  uploadBytesPerSecond: number;
  verifiedPieces: number;
  selectedPieces: number;
  connectedPeers: number;
  stopReason?: 'user_stopped' | 'service_shutdown';
  error?: string;
  retryAttempt?: number;
  nextRetryAt?: number;
};

export type TorrentDetail = TorrentSummary & {
  startedAt: number;
  downloadPath: string | null;
  sourceType: 'magnet' | 'http' | 'torrent_file' | 'unknown';
  pieceSize: number;
  fileCount: number;
  private: boolean;
  protocol: 'v1' | 'v2' | 'hybrid' | 'unknown';
  trackers: TorrentTracker[];
  peers: TorrentPeer[];
  peerDiagnostics: {
    observedAt: number;
    source: 'manual' | 'network';
    endpoint: string;
    status: 'queued' | 'connecting' | 'connected' | 'failed' | 'rejected';
    message: string;
  }[];
  files: { path: string; size: number; completedBytes?: number }[];
};

export type TorrentTracker = {
  url: string;
  status: 'not_contacted' | 'updating' | 'working' | 'empty' | 'cooling_down' | 'rejected' | 'failed' | 'enabled' | 'disabled';
  source?: 'torrent' | 'public' | 'tex' | 'local' | 'dht' | 'pex' | 'lsd';
  tier?: number | null;
  seeders?: number | null;
  leechers?: number | null;
  downloaded?: number | null;
  returnedPeers?: number | null;
  nextAnnounceAt?: number | null;
  message?: string | null;
};

const byteFields = [
  'totalBytes',
  'downloadedBytes',
  'uploadedBytes',
  'leftBytes',
  'downloadBytesPerSecond',
  'uploadBytesPerSecond',
] as const;

export function isTorrentSummary(value: unknown): value is TorrentSummary {
  if (!isRecord(value)) return false;
  if (typeof value.id !== 'string' || typeof value.name !== 'string') return false;
  if (!torrentStatuses.includes(value.status as TorrentStatus)) return false;
  if (!byteFields.every((field) => isNonNegativeNumber(value[field]))) return false;
  if (
    !Number.isSafeInteger(value.verifiedPieces) ||
    (value.verifiedPieces as number) < 0 ||
    !Number.isSafeInteger(value.selectedPieces) ||
    (value.selectedPieces as number) < 0 ||
    (value.verifiedPieces as number) > (value.selectedPieces as number)
  ) return false;
  if (!Number.isSafeInteger(value.connectedPeers) || (value.connectedPeers as number) < 0) {
    return false;
  }
  if (value.stopReason !== undefined && !['user_stopped', 'service_shutdown'].includes(value.stopReason as string)) return false;
  if (value.error !== undefined && typeof value.error !== 'string') return false;
  if (value.retryAttempt !== undefined && !isNonNegativeNumber(value.retryAttempt)) return false;
  return value.nextRetryAt === undefined || isNonNegativeNumber(value.nextRetryAt);
}

export function isTorrentDetail(value: unknown): value is TorrentDetail {
  if (!isTorrentSummary(value)) return false;
  const detail = value as TorrentSummary & Record<string, unknown>;
  return (
    Number.isSafeInteger(detail.startedAt) &&
    (detail.startedAt as number) >= 0 &&
    (detail.downloadPath === null ||
      (typeof detail.downloadPath === 'string' && detail.downloadPath.length > 0)) &&
    ['magnet', 'http', 'torrent_file', 'unknown'].includes(detail.sourceType as string) &&
    isNonNegativeNumber(detail.pieceSize) &&
    Number.isSafeInteger(detail.fileCount) &&
    (detail.fileCount as number) >= 0 &&
    typeof detail.private === 'boolean' &&
    ['v1', 'v2', 'hybrid', 'unknown'].includes(detail.protocol as string) &&
    Array.isArray(detail.trackers) && detail.trackers.every(isTorrentTracker) &&
    Array.isArray(detail.peers) && detail.peers.every(isTorrentPeer) &&
    Array.isArray(detail.peerDiagnostics) && detail.peerDiagnostics.every(isPeerDiagnostic) &&
    Array.isArray(detail.files) && detail.files.every((item) => isRecord(item) && typeof item.path === 'string' && isNonNegativeNumber(item.size) && (item.completedBytes === undefined || (isNonNegativeNumber(item.completedBytes) && item.completedBytes <= item.size)))
  );
}

function isTorrentTracker(value: unknown): boolean {
  if (!isRecord(value) || typeof value.url !== 'string') return false;
  if (!['not_contacted', 'updating', 'working', 'empty', 'cooling_down', 'rejected', 'failed', 'enabled', 'disabled'].includes(value.status as string)) return false;
  if (value.source !== undefined && !['torrent', 'public', 'tex', 'local', 'dht', 'pex', 'lsd'].includes(value.source as string)) return false;
  for (const key of ['tier', 'seeders', 'leechers', 'downloaded', 'returnedPeers', 'nextAnnounceAt'] as const) {
    if (value[key] !== undefined && value[key] !== null && !isNonNegativeInteger(value[key])) return false;
  }
  return value.message === undefined || value.message === null || typeof value.message === 'string';
}

function isPeerDiagnostic(value: unknown): boolean {
  return (
    isRecord(value) &&
    isNonNegativeNumber(value.observedAt) &&
    ['manual', 'network'].includes(value.source as string) &&
    typeof value.endpoint === 'string' &&
    ['queued', 'connecting', 'connected', 'failed', 'rejected'].includes(value.status as string) &&
    typeof value.message === 'string'
  );
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null;
}

function isNonNegativeNumber(value: unknown): value is number {
  return typeof value === 'number' && Number.isFinite(value) && value >= 0;
}

function isNonNegativeInteger(value: unknown): value is number {
  return Number.isSafeInteger(value) && (value as number) >= 0;
}
