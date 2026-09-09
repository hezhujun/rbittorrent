'use client';

import { useEffect, useState } from 'react';
import {
  fetchTorrents,
  fetchTorrent,
  estimateEtaSeconds,
  countTorrentsByFilter,
  filterTorrents,
  formatBytes,
  formatByteRate,
  formatEta,
  hasLiveTorrents,
  torrentRefreshDelay,
  hasStoppableTorrents,
  hasTorrentViewOverrides,
  hasRestartableTorrents,
  summarizeTorrents,
  sortTorrents,
  torrentCompletedBytes,
  torrentProgress,
  type TorrentDetail,
  type TorrentFilter,
  type TorrentSummary,
  type TorrentSort,
} from '../lib/torrents';
import { StopTorrentButton } from './stop-torrent-button';
import { StopAllTorrentsButton } from './stop-all-torrents-button';
import { RestartAllTorrentsButton } from './restart-all-torrents-button';
import { RemoveTorrentButton } from './remove-torrent-button';
import { RestartTorrentButton } from './restart-torrent-button';
import { updatePendingActionCount } from '../lib/pending-actions';

type ListState =
  | { kind: 'loading' }
  | { kind: 'ready'; torrents: TorrentSummary[] }
  | { kind: 'error' };

export function TorrentList({
  externalRefreshKey,
  addSubmissionPending,
}: {
  externalRefreshKey: number;
  addSubmissionPending: boolean;
}) {
  const [state, setState] = useState<ListState>({ kind: 'loading' });
  const [reloadKey, setReloadKey] = useState(0);
  const [filter, setFilter] = useState<TorrentFilter>('all');
  const [query, setQuery] = useState('');
  const [sort, setSort] = useState<TorrentSort>('service');
  const [batchActionPending, setBatchActionPending] = useState(false);
  const [batchActionError, setBatchActionError] = useState<string>();
  const [pendingRowMutationCount, setPendingRowMutationCount] = useState(0);

  function refresh() {
    setBatchActionError(undefined);
    setState({ kind: 'loading' });
    setReloadKey((key) => key + 1);
  }

  function reloadSnapshot() {
    setReloadKey((key) => key + 1);
  }

  function setBatchPending(pending: boolean) {
    setBatchActionPending(pending);
    if (pending) setBatchActionError(undefined);
  }

  function handleBatchFailure(message: string) {
    setBatchActionError(message);
    setReloadKey((key) => key + 1);
  }

  useEffect(() => {
    let active = true;
    let timer: ReturnType<typeof setTimeout> | undefined;

    const load = async (retryAfterError: boolean) => {
      try {
        const torrents = await fetchTorrents();
        if (!active) return;
        setState({ kind: 'ready', torrents });
        const refreshDelay = torrentRefreshDelay(torrents, addSubmissionPending);
        if (refreshDelay !== null) {
          timer = setTimeout(() => void load(true), refreshDelay);
        }
      } catch {
        if (!active) return;
        setState({ kind: 'error' });
        if (retryAfterError || addSubmissionPending) {
          const refreshDelay = addSubmissionPending ? 250 : 2_000;
          timer = setTimeout(() => void load(true), refreshDelay);
        }
      }
    };

    void load(false);
    return () => {
      active = false;
      if (timer !== undefined) clearTimeout(timer);
    };
  }, [externalRefreshKey, reloadKey, addSubmissionPending]);

  const overview = state.kind === 'ready' ? summarizeTorrents(state.torrents) : undefined;
  const hasLive = state.kind === 'ready' && hasLiveTorrents(state.torrents);
  const hasStoppable =
    state.kind === 'ready' && hasStoppableTorrents(state.torrents);
  const hasRestartable =
    state.kind === 'ready' && hasRestartableTorrents(state.torrents);
  const filterCounts =
    state.kind === 'ready' ? countTorrentsByFilter(state.torrents) : undefined;
  const viewHasOverrides = hasTorrentViewOverrides(filter, query, sort);
  const visibleTorrents =
    state.kind === 'ready'
      ? sortTorrents(filterTorrents(state.torrents, filter, query), sort)
      : [];
  const globalControlsDisabled = batchActionPending || pendingRowMutationCount > 0;

  return (
    <section id="torrents" className="transfers" aria-labelledby="transfers-title" aria-live="polite">
      <div className="transfers__heading">
        <div>
          <p className="eyebrow">TorrentTaskManager</p>
          <h2 id="transfers-title">Active transfers</h2>
        </div>
        <div className="transfers__tools">
          {hasLive && <span>Live · 2s</span>}
          {hasStoppable && (
            <StopAllTorrentsButton
              disabled={globalControlsDisabled}
              onFailed={handleBatchFailure}
              onPendingChange={setBatchPending}
              onStopped={reloadSnapshot}
            />
          )}
          {hasRestartable && (
            <RestartAllTorrentsButton
              disabled={globalControlsDisabled}
              onFailed={handleBatchFailure}
              onPendingChange={setBatchPending}
              onRestarted={reloadSnapshot}
            />
          )}
          <button
            type="button"
            onClick={refresh}
            disabled={state.kind === 'loading' || globalControlsDisabled}
          >
            Refresh
          </button>
        </div>
      </div>

      {batchActionError && (
        <p className="transfers__batch-error" role="alert">
          {batchActionError} Task statuses were refreshed because some changes may have succeeded.
        </p>
      )}

      {overview && (
        <>
          <dl className="transfer-overview" aria-label="Transfer totals">
            <div><dt>All tasks</dt><dd>{overview.totalCount}</dd></div>
            <div><dt>Active</dt><dd>{overview.activeCount}</dd></div>
            <div><dt>Overall</dt><dd>{overview.completionPercent}%</dd></div>
            <div><dt>Remaining</dt><dd>{formatBytes(overview.remainingBytes)}</dd></div>
            <div><dt>Total down</dt><dd>{formatByteRate(overview.downloadBytesPerSecond)}</dd></div>
            <div><dt>Total up</dt><dd>{formatByteRate(overview.uploadBytesPerSecond)}</dd></div>
          </dl>
          <div className="torrent-filterbar">
            <div className="torrent-filters" aria-label="Filter torrent tasks">
              {(['all', 'active', 'stopped', 'completed', 'failed'] as const).map((option) => (
                <button
                  type="button"
                  key={option}
                  aria-pressed={filter === option}
                  onClick={() => setFilter(option)}
                >
                  <span>{option}</span>
                  <strong aria-label={`${filterCounts?.[option] ?? 0} tasks`}>
                    {filterCounts?.[option] ?? 0}
                  </strong>
                </button>
              ))}
            </div>
            <div className="torrent-controls">
              {viewHasOverrides && (
                <button
                  className="torrent-controls__reset"
                  type="button"
                  onClick={() => {
                    setFilter('all');
                    setQuery('');
                    setSort('service');
                  }}
                >
                  Reset view
                </button>
              )}
              <label className="torrent-sort">
                <span>Sort torrents</span>
                <select value={sort} onChange={(event) => setSort(event.target.value as TorrentSort)}>
                  <option value="service">Service order</option>
                  <option value="name">Name</option>
                  <option value="progress">Progress</option>
                  <option value="speed">Download speed</option>
                  <option value="remaining">Remaining bytes</option>
                </select>
              </label>
              <label className="torrent-search">
                <span>Search torrents</span>
                <input
                  type="search"
                  value={query}
                  onChange={(event) => setQuery(event.target.value)}
                  placeholder="Name or task ID"
                />
              </label>
            </div>
          </div>
        </>
      )}

      {state.kind === 'loading' && <p className="transfers__notice">Reading torrent tasks…</p>}
      {state.kind === 'error' && (
        <div className="transfers__notice transfers__notice--error">
          <strong>Could not read torrent tasks.</strong>
          <span>Check that the local Rust service is running, then retry.</span>
        </div>
      )}
      {state.kind === 'ready' && state.torrents.length === 0 && (
        <div className="transfers__notice">
          <strong>No torrents yet.</strong>
          <span>Tasks started by the CLI or API will appear here.</span>
        </div>
      )}
      {state.kind === 'ready' && state.torrents.length > 0 && (
        visibleTorrents.length > 0 ? (
          <div className="torrent-list">
            {visibleTorrents.map((torrent) => (
              <TorrentRow
                key={torrent.id}
                torrent={torrent}
                mutationsDisabled={batchActionPending}
                onMutationPendingChange={(pending) =>
                  setPendingRowMutationCount((count) =>
                    updatePendingActionCount(count, pending),
                  )
                }
                onChanged={reloadSnapshot}
              />
            ))}
          </div>
        ) : (
          <div className="transfers__notice">
            <strong>No matching torrents.</strong>
            <span>Choose another filter to see the remaining tasks.</span>
          </div>
        )
      )}
    </section>
  );
}

type DetailState =
  | { kind: 'closed' }
  | { kind: 'loading' }
  | { kind: 'ready'; torrent: TorrentDetail }
  | { kind: 'error'; message: string };

function TorrentRow({
  torrent,
  mutationsDisabled,
  onMutationPendingChange,
  onChanged,
}: {
  torrent: TorrentSummary;
  mutationsDisabled: boolean;
  onMutationPendingChange: (pending: boolean) => void;
  onChanged: () => void;
}) {
  const [detail, setDetail] = useState<DetailState>({ kind: 'closed' });
  const [rowMutationPending, setRowMutationPending] = useState(false);
  const rowMutationsDisabled = mutationsDisabled || rowMutationPending;
  const completedBytes = torrentCompletedBytes(torrent);
  const progress = torrentProgress(torrent);

  function setRowPending(pending: boolean) {
    setRowMutationPending(pending);
    onMutationPendingChange(pending);
  }

  async function toggleDetail() {
    if (detail.kind !== 'closed') {
      setDetail({ kind: 'closed' });
      return;
    }
    setDetail({ kind: 'loading' });
    try {
      setDetail({ kind: 'ready', torrent: await fetchTorrent(torrent.id) });
    } catch (error) {
      setDetail({
        kind: 'error',
        message: error instanceof Error ? error.message : 'Could not load torrent details',
      });
    }
  }

  return (
    <article className="torrent-row">
      <div className="torrent-row__identity">
        <span className={`torrent-state torrent-state--${torrent.status}`}>
          {torrent.status.replaceAll('_', ' ')}
        </span>
        <h3>{torrent.name}</h3>
        <code>{torrent.id}</code>
      </div>
      <div className="torrent-row__progress">
        <div><span>Progress</span><strong>{progress}%</strong></div>
        <div className="progress-track" role="progressbar" aria-label={`${torrent.name} progress`} aria-valuemin={0} aria-valuemax={100} aria-valuenow={progress}>
          <span style={{ width: `${progress}%` }} />
        </div>
        <span className="torrent-row__progress-bytes">
          {formatBytes(completedBytes)} / {formatBytes(torrent.totalBytes)}
        </span>
      </div>
      <dl className="torrent-row__rates">
        <div><dt>Down</dt><dd>{formatByteRate(torrent.downloadBytesPerSecond)}</dd></div>
        <div><dt>Up</dt><dd>{formatByteRate(torrent.uploadBytesPerSecond)}</dd></div>
        <div><dt>ETA</dt><dd>{['resolving_metadata', 'waiting_for_retry'].includes(torrent.status) ? '—' : formatEta(estimateEtaSeconds(torrent.leftBytes, torrent.downloadBytesPerSecond))}</dd></div>
      </dl>
      <div className="torrent-row__actions">
        {!['resolving_metadata', 'waiting_for_retry'].includes(torrent.status) && (
          <button
            className="torrent-row__details-button"
            type="button"
            onClick={() => void toggleDetail()}
            aria-expanded={detail.kind !== 'closed'}
          >
            {detail.kind === 'loading' ? 'Loading…' : detail.kind === 'closed' ? 'Details' : 'Close'}
          </button>
        )}
        {['resolving_metadata', 'waiting_for_retry', 'running'].includes(torrent.status) && (
          <StopTorrentButton
            taskId={torrent.id}
            taskName={torrent.name}
            disabled={rowMutationsDisabled}
            onPendingChange={setRowPending}
            onStopped={onChanged}
          />
        )}
        {['stopped', 'completed', 'failed'].includes(torrent.status) && (
          <RestartTorrentButton
            taskId={torrent.id}
            taskName={torrent.name}
            disabled={rowMutationsDisabled}
            onPendingChange={setRowPending}
            onRestarted={onChanged}
          />
        )}
        {['stopped', 'completed', 'failed'].includes(torrent.status) && (
          <RemoveTorrentButton
            taskId={torrent.id}
            taskName={torrent.name}
            disabled={rowMutationsDisabled}
            onPendingChange={setRowPending}
            onRemoved={onChanged}
          />
        )}
      </div>
      {detail.kind === 'ready' && <TorrentDetailPanel torrent={detail.torrent} />}
      {detail.kind === 'error' && <p className="torrent-row__detail-error" role="alert">{detail.message}</p>}
      {torrent.error && (
        <p className="torrent-row__error">
          {torrent.status === 'waiting_for_retry' && torrent.retryAttempt !== undefined && torrent.nextRetryAt !== undefined
            ? `Attempt ${torrent.retryAttempt} failed · retrying ${new Date(torrent.nextRetryAt * 1_000).toLocaleTimeString()}: `
            : ''}
          {torrent.error}
        </p>
      )}
    </article>
  );
}

function TorrentDetailPanel({ torrent }: { torrent: TorrentDetail }) {
  return (
    <dl className="torrent-detail">
      <div><dt>Total size</dt><dd>{formatBytes(torrent.totalBytes)}</dd></div>
      <div><dt>Remaining</dt><dd>{formatBytes(torrent.leftBytes)}</dd></div>
      <div><dt>Downloaded traffic</dt><dd>{formatBytes(torrent.downloadedBytes)}</dd></div>
      <div><dt>Uploaded traffic</dt><dd>{formatBytes(torrent.uploadedBytes)}</dd></div>
      <div><dt>Started</dt><dd>{new Date(torrent.startedAt * 1_000).toLocaleString()}</dd></div>
      <div><dt>Source type</dt><dd>{formatSourceType(torrent.sourceType)}</dd></div>
      <div><dt>Verified pieces</dt><dd>{torrent.verifiedPieces} / {torrent.selectedPieces}</dd></div>
      <div className="torrent-detail__path"><dt>Download path</dt><dd>{torrent.downloadPath}</dd></div>
    </dl>
  );
}

function formatSourceType(sourceType: TorrentDetail['sourceType']): string {
  if (sourceType === 'torrent_file') return 'Torrent file';
  if (sourceType === 'http') return 'HTTP URL';
  if (sourceType === 'magnet') return 'Magnet link';
  return 'Unknown';
}
