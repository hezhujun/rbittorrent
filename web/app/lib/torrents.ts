import { isTorrentSummary, isTorrentDetail, type TorrentSummary, type TorrentDetail } from './contracts/torrents';
export { torrentStatuses } from './contracts/torrents';
export type { TorrentStatus, TorrentSummary, TorrentDetail, TorrentTracker } from './contracts/torrents';
import { translate, type Locale } from './i18n';
export type TorrentOverview = {
  totalCount: number;
  activeCount: number;
  completionPercent: number;
  remainingBytes: number;
  downloadBytesPerSecond: number;
  uploadBytesPerSecond: number;
};

export type TorrentFilter = 'all' | 'active' | 'stopped' | 'completed' | 'failed';
export type TorrentFilterCounts = Record<TorrentFilter, number>;
export type TorrentSort = 'service' | 'name' | 'progress' | 'speed' | 'remaining';

export type TorrentListState = {
  connection: 'loading' | 'online' | 'offline';
  torrents?: TorrentSummary[];
};

export function torrentListLoaded(torrents: TorrentSummary[]): TorrentListState {
  return { connection: 'online', torrents };
}

export function torrentListUnavailable(previous: TorrentListState): TorrentListState {
  return { connection: 'offline', torrents: previous.torrents };
}

export function torrentListRefreshing(previous: TorrentListState): TorrentListState {
  return { connection: 'loading', torrents: previous.torrents };
}

import { apiFetch, type Fetcher } from './auth';

export async function fetchTorrents(fetcher: Fetcher = apiFetch, signal?: AbortSignal): Promise<TorrentSummary[]> {
  const response = await fetcher('/api/v1/torrents', {
    headers: { accept: 'application/json' }, ...(signal ? { signal } : {}),
  });
  if (!response.ok) throw new Error(`Torrent list request failed: ${response.status}`);

  const payload: unknown = await response.json();
  if (!Array.isArray(payload) || !payload.every(isTorrentSummary)) {
    throw new Error('Invalid torrent list response');
  }
  return payload;
}

export async function fetchTorrent(
  taskId: string,
  fetcher: Fetcher = apiFetch,
  signal?: AbortSignal,
): Promise<TorrentDetail> {
  const response = await fetcher(`/api/v1/torrents/${encodeURIComponent(taskId)}`, {
    headers: { accept: 'application/json' }, ...(signal ? { signal } : {}),
  });
  if (!response.ok) throw new Error(`Torrent detail request failed: ${response.status}`);

  const payload: unknown = await response.json();
  if (!isTorrentDetail(payload)) throw new Error('Invalid torrent detail response');
  return payload;
}

export function torrentProgress(torrent: TorrentSummary): number {
  if (torrent.totalBytes === 0) {
    return torrent.status === 'completed' && torrent.leftBytes === 0 ? 100 : 0;
  }
  return completionPercent(torrent.totalBytes, torrent.leftBytes);
}

export function fileProgress(file: { size: number; completedBytes?: number }): string {
  if (file.completedBytes === undefined) return '—';
  return `${completionPercent(file.size, file.size - file.completedBytes)}%`;
}

// Reserve 100% for verified completion, even when a tiny remainder rounds away.
function completionPercent(totalBytes: number, leftBytes: number): number {
  if (leftBytes === 0) return 100;
  const completedBytes = totalBytes - Math.min(leftBytes, totalBytes);
  return Math.min(99.99, Math.round((completedBytes / totalBytes) * 10_000) / 100);
}

export function torrentCompletedBytes(torrent: TorrentSummary): number {
  return torrent.totalBytes - Math.min(torrent.leftBytes, torrent.totalBytes);
}

export function hasLiveTorrents(torrents: TorrentSummary[]): boolean {
  return torrents.some(
    ({ status }) =>
      status === 'resolving_metadata' ||
      status === 'waiting_for_retry' ||
      status === 'running' ||
      status === 'stopping',
  );
}

export function torrentRefreshDelay(
  torrents: TorrentSummary[],
  addSubmissionPending: boolean,
): number | null {
  if (addSubmissionPending) return 250;
  return hasLiveTorrents(torrents) ? 1_000 : null;
}

export function hasStoppableTorrents(torrents: TorrentSummary[]): boolean {
  return torrents.some(
    ({ status }) =>
      status === 'resolving_metadata' ||
      status === 'waiting_for_retry' ||
      status === 'running' ||
      status === 'stopping',
  );
}

export function hasRestartableTorrents(torrents: TorrentSummary[]): boolean {
  return torrents.some(({ status }) => status === 'stopped' || status === 'failed');
}

export function summarizeTorrents(torrents: TorrentSummary[]): TorrentOverview {
  const overview: TorrentOverview = {
    totalCount: torrents.length,
    activeCount: 0,
    completionPercent: 0,
    remainingBytes: 0,
    downloadBytesPerSecond: 0,
    uploadBytesPerSecond: 0,
  };
  let totalBytes = 0;
  for (const torrent of torrents) {
    totalBytes += torrent.totalBytes;
    overview.remainingBytes += Math.min(torrent.leftBytes, torrent.totalBytes);
    if (
      torrent.status !== 'resolving_metadata' &&
      torrent.status !== 'waiting_for_retry' &&
      torrent.status !== 'running' &&
      torrent.status !== 'stopping'
    ) continue;
    overview.activeCount += 1;
    overview.downloadBytesPerSecond += torrent.downloadBytesPerSecond;
    overview.uploadBytesPerSecond += torrent.uploadBytesPerSecond;
  }
  if (totalBytes > 0) {
    overview.completionPercent = completionPercent(totalBytes, overview.remainingBytes);
  } else if (
    torrents.length > 0 &&
    torrents.every(({ status, leftBytes }) => status === 'completed' && leftBytes === 0)
  ) {
    overview.completionPercent = 100;
  }
  return overview;
}

export function filterTorrents(
  torrents: TorrentSummary[],
  filter: TorrentFilter,
  query = '',
): TorrentSummary[] {
  const statusMatches =
    filter === 'all'
      ? torrents
      : torrents.filter(({ status }) =>
          filter === 'active'
            ? status === 'resolving_metadata' ||
              status === 'waiting_for_retry' ||
              status === 'running' ||
              status === 'stopping'
            : status === filter,
        );
  const normalizedQuery = query.trim().toLowerCase();
  if (!normalizedQuery) return statusMatches;
  return statusMatches.filter(
    ({ id, name }) =>
      id.toLowerCase().includes(normalizedQuery) || name.toLowerCase().includes(normalizedQuery),
  );
}

export function countTorrentsByFilter(torrents: TorrentSummary[]): TorrentFilterCounts {
  const counts: TorrentFilterCounts = {
    all: torrents.length,
    active: 0,
    stopped: 0,
    completed: 0,
    failed: 0,
  };
  for (const { status } of torrents) {
    if (
      status === 'resolving_metadata' ||
      status === 'waiting_for_retry' ||
      status === 'running' ||
      status === 'stopping'
    ) {
      counts.active += 1;
    }
    if (status === 'stopped') counts.stopped += 1;
    if (status === 'completed') counts.completed += 1;
    if (status === 'failed') counts.failed += 1;
  }
  return counts;
}

export function hasTorrentViewOverrides(
  filter: TorrentFilter,
  query: string,
  sort: TorrentSort,
): boolean {
  return filter !== 'all' || query.trim().length > 0 || sort !== 'service';
}

export function sortTorrents(
  torrents: TorrentSummary[],
  sort: TorrentSort,
): TorrentSummary[] {
  const sorted = [...torrents];
  if (sort === 'service') return sorted;
  sorted.sort((left, right) => {
    let comparison = 0;
    if (sort === 'name') comparison = left.name.localeCompare(right.name);
    if (sort === 'progress') comparison = torrentProgress(right) - torrentProgress(left);
    if (sort === 'speed') {
      comparison = right.downloadBytesPerSecond - left.downloadBytesPerSecond;
    }
    if (sort === 'remaining') comparison = right.leftBytes - left.leftBytes;
    return comparison || left.id.localeCompare(right.id);
  });
  return sorted;
}

export function formatByteRate(bytesPerSecond: number): string {
  if (bytesPerSecond < 1_000) return `${bytesPerSecond} B/s`;
  if (bytesPerSecond < 1_000_000) return `${formatUnit(bytesPerSecond / 1_000)} kB/s`;
  if (bytesPerSecond < 1_000_000_000) return `${formatUnit(bytesPerSecond / 1_000_000)} MB/s`;
  return `${formatUnit(bytesPerSecond / 1_000_000_000)} GB/s`;
}

export function formatBytes(bytes: number): string {
  if (bytes < 1_000) return `${bytes} B`;
  if (bytes < 1_000_000) return `${formatUnit(bytes / 1_000)} kB`;
  if (bytes < 1_000_000_000) return `${formatUnit(bytes / 1_000_000)} MB`;
  return `${formatUnit(bytes / 1_000_000_000)} GB`;
}

export function estimateEtaSeconds(
  leftBytes: number,
  downloadBytesPerSecond: number,
): number | null {
  if (leftBytes === 0) return 0;
  if (downloadBytesPerSecond === 0) return null;
  return Math.ceil(leftBytes / downloadBytesPerSecond);
}

export function formatEta(seconds: number | null, locale: Locale = 'en'): string {
  if (seconds === null) return '—';
  if (seconds === 0) return translate(locale, 'Done');
  if (seconds < 60) return locale === 'zh-CN' ? `${seconds}秒` : `${seconds}s`;

  const days = Math.floor(seconds / 86_400);
  const hours = Math.floor((seconds % 86_400) / 3_600);
  const minutes = Math.floor((seconds % 3_600) / 60);
  const remainingSeconds = seconds % 60;
  if (days > 0) return locale === 'zh-CN' ? `${days}天 ${hours}小时` : `${days}d ${hours}h`;
  if (hours > 0) return locale === 'zh-CN' ? `${hours}小时 ${minutes}分钟` : `${hours}h ${minutes}m`;
  return locale === 'zh-CN' ? `${minutes}分钟 ${remainingSeconds}秒` : `${minutes}m ${remainingSeconds}s`;
}

function formatUnit(value: number): string {
  return new Intl.NumberFormat('en', { maximumFractionDigits: 1 }).format(value);
}
