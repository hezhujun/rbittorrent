'use client';
import { PeerTable } from './peer-table';
import { useI18n } from './language-provider';

import { useEffect, useRef, useState, type FormEvent } from 'react';
import { watchRequest } from '../lib/watch-request';
import { useStartup } from './startup-provider';
import { hasRecoveryTasks, taskRecovery } from '../lib/startup';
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
  torrentListLoaded,
  torrentListRefreshing,
  torrentListUnavailable,
  torrentCompletedBytes,
  torrentProgress,
  fileProgress,
  type TorrentDetail,
  type TorrentFilter,
  type TorrentSummary,
  type TorrentSort,
  type TorrentListState,
  type TorrentTracker,
} from '../lib/torrents';
import { StopTorrentButton } from './stop-torrent-button';
import { StopAllTorrentsButton } from './stop-all-torrents-button';
import { RestartAllTorrentsButton } from './restart-all-torrents-button';
import { RemoveTorrentButton } from './remove-torrent-button';
import { RestartTorrentButton } from './restart-torrent-button';
import { updatePendingActionCount } from '../lib/pending-actions';
import { addTorrentPeer, canAddTorrentPeer } from '../lib/add-peer';
import { torrentMagnetLink } from '../lib/torrent-magnet-link';
import { copyText } from '../lib/clipboard';

export function TorrentList({
  externalRefreshKey,
  addSubmissionPending,
}: {
  externalRefreshKey: number;
  addSubmissionPending: boolean;
}) {
  const { t } = useI18n();
  const startup = useStartup();
  const startupPhase = startup.snapshot?.phase ?? (startup.snapshot === null ? 'legacy' : 'checking');
  const [state, setState] = useState<TorrentListState>({ connection: 'loading' });
  const [reloadKey, setReloadKey] = useState(0);
  const [filter, setFilter] = useState<TorrentFilter>('all');
  const [query, setQuery] = useState('');
  const [sort, setSort] = useState<TorrentSort>('service');
  const [batchActionPending, setBatchActionPending] = useState(false);
  const [batchActionError, setBatchActionError] = useState<string>();
  const [pendingRowMutationCount, setPendingRowMutationCount] = useState(0);

  function refresh() {
    setBatchActionError(undefined);
    setState(torrentListRefreshing);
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

  useEffect(() => watchRequest(
    signal => fetchTorrents(undefined, signal),
    torrents => setState(torrentListLoaded(torrents)),
    () => setState(torrentListUnavailable),
    {
      successDelay: torrents => startupPhase === 'recovering' ? 1000 : torrentRefreshDelay(torrents, addSubmissionPending),
      failureDelay: addSubmissionPending ? 250 : 1000,
    },
  ), [externalRefreshKey, reloadKey, addSubmissionPending, startupPhase]);

  const torrents = state.torrents;
  const overview = torrents ? summarizeTorrents(torrents) : undefined;
  const hasLive = torrents !== undefined && hasLiveTorrents(torrents);
  const hasStoppable = hasRecoveryTasks(startup) || torrents !== undefined && hasStoppableTorrents(torrents);
  const hasRestartable =
    torrents !== undefined && hasRestartableTorrents(torrents);
  const filterCounts =
    torrents ? countTorrentsByFilter(torrents) : undefined;
  const viewHasOverrides = hasTorrentViewOverrides(filter, query, sort);
  const visibleTorrents =
    torrents
      ? sortTorrents(filterTorrents(torrents, filter, query), sort)
      : [];
  const serviceOffline = state.connection === 'offline';
  const globalControlsDisabled =
    serviceOffline || batchActionPending || pendingRowMutationCount > 0;

  return (
    <section id="torrents" className="transfers" aria-labelledby="transfers-title" aria-live="polite">
      <div className="transfers__heading">
        <div>
          <p className="eyebrow">{t("TorrentTaskManager")}</p>
          <h2 id="transfers-title">{t("Active transfers")}</h2>
        </div>
        <div className="transfers__tools">
          {hasLive && !serviceOffline && <span title={t("Refreshes every second; speeds use five weighted 1-second windows")}>{t("Live · 1s")}</span>}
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
              disabled={globalControlsDisabled || startup.mutationsBlocked}
              onFailed={handleBatchFailure}
              onPendingChange={setBatchPending}
              onRestarted={reloadSnapshot}
            />
          )}
          <button
            type="button"
            onClick={refresh}
            disabled={
              state.connection === 'loading' ||
              batchActionPending ||
              pendingRowMutationCount > 0
            }
          >
            {t("Refresh")}</button>
        </div>
      </div>

      {batchActionError && (
        <p className="transfers__batch-error" role="alert">
          {t(batchActionError)} {t("Task statuses were refreshed because some changes may have succeeded.")}</p>
      )}

      {serviceOffline && torrents !== undefined && (
        <p className="transfers__offline" role="status">
          {t("Service offline · showing the last successful snapshot. Task actions are disabled.")}</p>
      )}

      {overview && (
        <>
          <dl className="transfer-overview" aria-label={t("Transfer totals")}>
            <div><dt>{t("All tasks")}</dt><dd>{overview.totalCount}</dd></div>
            <div><dt>{t("Active")}</dt><dd>{overview.activeCount}</dd></div>
            <div><dt>{t("Overall")}</dt><dd>{overview.completionPercent}%</dd></div>
            <div><dt>{t("Remaining")}</dt><dd>{formatBytes(overview.remainingBytes)}</dd></div>
            <div><dt>{t("Total down")}</dt><dd>{formatByteRate(overview.downloadBytesPerSecond)}</dd></div>
            <div><dt>{t("Total up")}</dt><dd>{formatByteRate(overview.uploadBytesPerSecond)}</dd></div>
          </dl>
          <div className="torrent-filterbar">
            <div className="torrent-filters" aria-label={t("Filter torrent tasks")}>
              {(['all', 'active', 'stopped', 'completed', 'failed'] as const).map((option) => (
                <button
                  type="button"
                  key={option}
                  aria-pressed={filter === option}
                  onClick={() => setFilter(option)}
                >
                  <span>{t(option)}</span>
                  <strong aria-label={t('{count} tasks', { count: filterCounts?.[option] ?? 0 })}>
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
                  {t("Reset view")}</button>
              )}
              <label className="torrent-sort">
                <span>{t("Sort torrents")}</span>
                <select value={sort} onChange={(event) => setSort(event.target.value as TorrentSort)}>
                  <option value="service">{t("Service order")}</option>
                  <option value="name">{t("Name")}</option>
                  <option value="progress">{t("Progress")}</option>
                  <option value="speed">{t("Download speed")}</option>
                  <option value="remaining">{t("Remaining bytes")}</option>
                </select>
              </label>
              <label className="torrent-search">
                <span>{t("Search torrents")}</span>
                <input
                  type="search"
                  value={query}
                  onChange={(event) => setQuery(event.target.value)}
                  placeholder={t("Name or task ID")}
                />
              </label>
            </div>
          </div>
        </>
      )}

      {state.connection === 'loading' && torrents === undefined && <p className="transfers__notice">{t("Reading torrent tasks…")}</p>}
      {state.connection === 'offline' && torrents === undefined && (
        <div className="transfers__notice transfers__notice--error">
          <strong>{t("Could not read torrent tasks.")}</strong>
          <span>{t("Check that the local Rust service is running, then retry.")}</span>
        </div>
      )}
      {torrents !== undefined && torrents.length === 0 && (
        <div className="transfers__notice">
          <strong>{t("No torrents yet.")}</strong>
          <span>{t("Tasks started by the CLI or API will appear here.")}</span>
        </div>
      )}
      {torrents !== undefined && torrents.length > 0 && (
        visibleTorrents.length > 0 ? (
          <div className="torrent-list">
            {visibleTorrents.map((torrent) => (
              <TorrentRow
                key={torrent.id}
                torrent={torrent}
                mutationsDisabled={serviceOffline || batchActionPending}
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
            <strong>{t("No matching torrents.")}</strong>
            <span>{t("Choose another filter to see the remaining tasks.")}</span>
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
  const { t, locale } = useI18n();
  const startup = useStartup();
  const recovery = taskRecovery(startup, torrent.id);
  const recovering = startup.snapshot?.phase === 'recovering';
  const [detail, setDetail] = useState<DetailState>({ kind: 'closed' });
  const detailRequest = useRef(0);
  const [detailRefreshError, setDetailRefreshError] = useState<string>();
  const detailOpen = detail.kind === 'ready';
  const live = ['running', 'stopping', 'resolving_metadata', 'waiting_for_retry'].includes(torrent.status);
  useEffect(() => {
    if (!detailOpen) return;
    return watchRequest(
      signal => fetchTorrent(torrent.id, undefined, signal),
      (updated) => { setDetail({ kind: 'ready', torrent: updated }); setDetailRefreshError(undefined); },
      () => setDetailRefreshError('Could not refresh details; showing the last received data'),
      { initialDelay: 1000, successDelay: live || recovering ? 1000 : null, failureDelay: 1000 },
    );
  }, [detailOpen, live, recovering, torrent.id]);
  useEffect(() => () => { detailRequest.current += 1; }, []);

  const [rowMutationPending, setRowMutationPending] = useState(false);
  const rowMutationsDisabled = mutationsDisabled || rowMutationPending;
  const completedBytes = torrentCompletedBytes(torrent);
  const progress = torrentProgress(torrent);

  function setRowPending(pending: boolean) {
    setRowMutationPending(pending);
    onMutationPendingChange(pending);
  }

  async function toggleDetail() {
    const request = ++detailRequest.current;
    setDetailRefreshError(undefined);
    if (detail.kind !== 'closed') {
      setDetail({ kind: 'closed' });
      return;
    }
    setDetail({ kind: 'loading' });
    try {
      const updated = await fetchTorrent(torrent.id);
      if (request === detailRequest.current) setDetail({ kind: 'ready', torrent: updated });
    } catch (error) {
      if (request !== detailRequest.current) return;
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
          {t(recovery === 'current' ? 'Restoring task' : recovery === 'queued' ? 'Waiting for recovery' : torrent.status.replaceAll('_', ' '))}
        </span>
        <h3>{torrent.name}</h3>
        <code>{torrent.id}</code>
        {torrent.status === 'stopped' && torrent.stopReason && (
          <small>{torrent.stopReason === 'service_shutdown' ? t("Interrupted by service shutdown") : t("Stopped by user")}</small>
        )}
      </div>
      <div className="torrent-row__progress">
        <div><span>{t("Progress")}</span><strong>{progress}%</strong></div>
        <div className="progress-track" role="progressbar" aria-label={t('{name} progress', { name: torrent.name })} aria-valuemin={0} aria-valuemax={100} aria-valuenow={progress}>
          <span style={{ width: `${progress}%` }} />
        </div>
        <span className="torrent-row__progress-bytes">
          {torrent.verifiedPieces} / {torrent.selectedPieces} {t("pieces · ")}{formatBytes(completedBytes)} / {formatBytes(torrent.totalBytes)}
          {torrent.leftBytes > 0 && <> · {t("Remaining")}: {formatBytes(torrent.leftBytes)}</>}
        </span>
      </div>
      <dl className="torrent-row__rates">
        <div><dt>{t("Connected")}</dt><dd>{torrent.connectedPeers}</dd></div>
        <div><dt>{t("Down")}</dt><dd>{formatByteRate(torrent.downloadBytesPerSecond)}</dd></div>
        <div><dt>{t("Up")}</dt><dd>{formatByteRate(torrent.uploadBytesPerSecond)}</dd></div>
        <div><dt>{t("ETA")}</dt><dd>{['resolving_metadata', 'waiting_for_retry'].includes(torrent.status) ? '—' : formatEta(estimateEtaSeconds(torrent.leftBytes, torrent.downloadBytesPerSecond), locale)}</dd></div>
        <div><dt>{t("Downloaded")}</dt><dd>{formatBytes(torrent.downloadedBytes)}</dd></div>
        <div><dt>{t("Uploaded")}</dt><dd>{formatBytes(torrent.uploadedBytes)}</dd></div>
      </dl>
      <div className="torrent-row__actions">
        <button
            className="torrent-row__details-button"
            type="button"
            onClick={() => void toggleDetail()}
            aria-expanded={detail.kind !== 'closed'}
          >
            {detail.kind === 'loading' ? t("Loading…") : detail.kind === 'closed' ? t("Details") : t("Close")}
          </button>
        {(recovery !== undefined || ['resolving_metadata', 'waiting_for_retry', 'running'].includes(torrent.status)) && (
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
            disabled={rowMutationsDisabled || startup.mutationsBlocked}
            onPendingChange={setRowPending}
            onRestarted={onChanged}
          />
        )}
        {['stopped', 'completed', 'failed'].includes(torrent.status) && (
          <RemoveTorrentButton
            taskId={torrent.id}
            taskName={torrent.name}
            disabled={rowMutationsDisabled || startup.mutationsBlocked}
            onPendingChange={setRowPending}
            onRemoved={onChanged}
          />
        )}
      </div>
      {detail.kind === 'ready' && (
        <TorrentDetailPanel
          torrent={detail.torrent}
          disabled={rowMutationsDisabled || startup.mutationsBlocked}
          onPendingChange={setRowPending}
          onChanged={onChanged}
          onDetailChanged={(updated) => setDetail({ kind: 'ready', torrent: updated })}
        />
      )}
      {detailRefreshError && detail.kind === 'ready' && <p role="status">{t(detailRefreshError)}</p>}
      {detail.kind === 'error' && <p className="torrent-row__detail-error" role="alert">{t(detail.message)}</p>}
      {torrent.error && (
        <p className="torrent-row__error">
          {torrent.status === 'waiting_for_retry' && torrent.retryAttempt !== undefined && torrent.nextRetryAt !== undefined
            ? t('Attempt {attempt} failed · retrying {time}: ', { attempt: torrent.retryAttempt, time: new Date(torrent.nextRetryAt * 1_000).toLocaleTimeString(locale) })
            : ''}
          {torrent.error}
        </p>
      )}
    </article>
  );
}

function TorrentDetailPanel({
  torrent,
  disabled,
  onPendingChange,
  onChanged,
  onDetailChanged,
}: {
  torrent: TorrentDetail;
  disabled: boolean;
  onPendingChange: (pending: boolean) => void;
  onChanged: () => void;
  onDetailChanged: (torrent: TorrentDetail) => void;
}) {
  const { t, locale } = useI18n();
  const [tab, setTab] = useState<'general' | 'trackers' | 'peers' | 'content'>('general');
  const [peer, setPeer] = useState('');
  const [peerPending, setPeerPending] = useState(false);
  const [peerError, setPeerError] = useState<string>();
  const [copyStatus, setCopyStatus] = useState<'copied' | 'failed'>();
  const completedBytes = torrentCompletedBytes(torrent);
  const eta = ['resolving_metadata', 'waiting_for_retry'].includes(torrent.status)
    ? '—'
    : formatEta(estimateEtaSeconds(torrent.leftBytes, torrent.downloadBytesPerSecond), locale);
  const pendingMetadata = torrent.protocol === 'unknown' && torrent.sourceType === 'magnet';
  const canAddPeer = canAddTorrentPeer(torrent);
  const peerSubmitDisabled = disabled || peerPending || !canAddPeer || peer.trim() === '';
  const magnetLink = torrentMagnetLink(torrent);

  async function submitPeer(event: FormEvent<HTMLFormElement>) {
    event.preventDefault();
    if (peerSubmitDisabled) return;
    setPeerPending(true);
    onPendingChange(true);
    setPeerError(undefined);
    try {
      await addTorrentPeer(torrent.id, peer);
      setPeer('');
      const updated = await fetchTorrent(torrent.id);
      onDetailChanged(updated);
      onChanged();
    } catch (error) {
      setPeerError(error instanceof Error ? error.message : 'Could not add peer');
    } finally {
      setPeerPending(false);
      onPendingChange(false);
    }
  }

  async function copyMagnetLink() {
    if (magnetLink === undefined) return;
    try {
      await copyText(magnetLink);
      setCopyStatus('copied');
    } catch {
      setCopyStatus('failed');
    }
  }

  return (
    <div className="torrent-detail-shell">
      <div className="torrent-detail-toolbar">
        <div className="torrent-detail-tabs" role="tablist" aria-label={t("Torrent details")}>
          {(['general', 'trackers', 'peers', 'content'] as const).map((item) => (
            <button key={item} type="button" role="tab" aria-selected={tab === item} onClick={() => setTab(item)}>{t(item[0].toUpperCase() + item.slice(1))}</button>
          ))}
        </div>
        <div className="torrent-detail-copy">
          <button type="button" disabled={magnetLink === undefined} onClick={() => void copyMagnetLink()}>{t("Copy magnet")}</button>
          {copyStatus && <span role="status">{copyStatus === 'copied' ? t("Magnet copied") : t("Copy failed")}</span>}
        </div>
      </div>
      {tab === 'general' && <dl className="torrent-detail">
      <div><dt>{t("Status")}</dt><dd>{t(torrent.status.replaceAll('_', ' '))}</dd></div>
      {torrent.stopReason && <div><dt>{t("Stop reason")}</dt><dd>{torrent.stopReason === 'service_shutdown' ? t("Service shutdown") : t("User stopped")}</dd></div>}
      <div><dt>{t("Progress")}</dt><dd>{torrentProgress(torrent)}%</dd></div>
      <div><dt>{t("Connected peers")}</dt><dd>{torrent.connectedPeers}</dd></div>
      <div><dt>{t("Protocol")}</dt><dd>{t(torrent.protocol)}</dd></div>
      <div><dt>{t("Private")}</dt><dd>{torrent.private ? t("Yes") : t("No")}</dd></div>
      <div><dt>{t("Files")}</dt><dd>{torrent.fileCount}</dd></div>
      <div><dt>{t("Piece size")}</dt><dd>{formatBytes(torrent.pieceSize)}</dd></div>
      <div><dt>{t("ETA")}</dt><dd>{eta}</dd></div>
      <div><dt>{t("Total size")}</dt><dd>{formatBytes(torrent.totalBytes)}</dd></div>
      <div><dt>{t("Completed")}</dt><dd>{formatBytes(completedBytes)}</dd></div>
      <div><dt>{t("Remaining")}</dt><dd>{formatBytes(torrent.leftBytes)}</dd></div>
      <div><dt>{t("Download speed")}</dt><dd>{formatByteRate(torrent.downloadBytesPerSecond)}</dd></div>
      <div><dt>{t("Upload speed")}</dt><dd>{formatByteRate(torrent.uploadBytesPerSecond)}</dd></div>
      <div><dt>{t("Downloaded traffic")}</dt><dd>{formatBytes(torrent.downloadedBytes)}</dd></div>
      <div><dt>{t("Uploaded traffic")}</dt><dd>{formatBytes(torrent.uploadedBytes)}</dd></div>
      <div><dt>{t("Started")}</dt><dd>{new Date(torrent.startedAt * 1_000).toLocaleString(locale)}</dd></div>
      <div><dt>{t("Source type")}</dt><dd>{t(formatSourceType(torrent.sourceType))}</dd></div>
      <div><dt>{t("Verified pieces")}</dt><dd>{torrent.verifiedPieces} / {torrent.selectedPieces}</dd></div>
      <div className="torrent-detail__path"><dt>{t("Download path")}</dt><dd>{torrent.downloadPath ?? t("Metadata is not available")}</dd></div>
      </dl>}
      {tab === 'trackers' && (
        <>
          <p className="torrent-detail-empty">
            {t("DHT, PeX, LSD and TEX show discovery activity first. Returned is the latest peer-candidate count, not connected peers. Seeds and leechers are Tracker estimates; a dash means unavailable or not applicable.")}</p>
          <DetailTable
            headers={['Source', 'Endpoint', 'Tier', 'Status', 'Seeds', 'Leechers', 'Returned', 'Next announce', 'Message']}
            rows={torrent.trackers.map((tracker) => [
              t(formatTrackerSource(tracker.source)),
              tracker.url,
              tracker.tier === undefined || tracker.tier === null ? '—' : String(tracker.tier + 1),
              t(formatTrackerStatus(tracker.status)),
              formatOptionalCount(tracker.seeders, locale),
              formatOptionalCount(tracker.leechers, locale),
              formatOptionalCount(tracker.returnedPeers, locale),
              tracker.nextAnnounceAt === undefined || tracker.nextAnnounceAt === null
                ? '—'
                : new Date(tracker.nextAnnounceAt * 1_000).toLocaleTimeString(locale),
              tracker.message ?? '—',
            ])}
            empty={t("No trackers or discovery sources")}
          />
        </>
      )}
      {tab === 'peers' && (
        <>
          <form className="torrent-peer-form" onSubmit={(event) => void submitPeer(event)}>
            <label>
              <span>{t("Manual peer")}</span>
              <input
                value={peer}
                onChange={(event) => setPeer(event.target.value)}
                placeholder="127.0.0.1:6881"
                disabled={disabled || peerPending || !canAddPeer}
              />
            </label>
            <button type="submit" disabled={peerSubmitDisabled}>
              {peerPending ? t("Adding…") : t("Add peer")}
            </button>
          </form>
          {pendingMetadata && <p role="status">{t("Peers are saved for the next metadata attempt. For failed or stopped tasks, click Restart after adding a peer.")}</p>}
          {peerError && <p className="torrent-peer-form__error" role="alert">{t(peerError)}</p>}
          <PeerTable peers={torrent.peers} />
          <DetailTable
            headers={['Observed', 'Source', 'Endpoint', 'Status', 'Message']}
            rows={torrent.peerDiagnostics.map((item) => [
              new Date(item.observedAt * 1_000).toLocaleTimeString(locale),
              t(item.source),
              item.endpoint,
              t(item.status),
              item.message,
            ])}
            empty={t("No recent peer connection attempts")}
          />
        </>
      )}
      {tab === 'content' && <DetailTable headers={['Path', 'Size', 'Completed', 'Progress']} rows={torrent.files.map((file) => [file.path, formatBytes(file.size), file.completedBytes === undefined ? '—' : formatBytes(file.completedBytes), fileProgress(file)])} empty={t("Metadata is not available")} />}
    </div>
  );
}

function DetailTable({ headers, rows, empty }: { headers: string[]; rows: string[][]; empty: string }) {
  const { t } = useI18n();
  if (rows.length === 0) return <p className="torrent-detail-empty">{t(empty)}</p>;
  return <div className="torrent-detail-table-wrap"><table className="torrent-detail-table"><thead><tr>{headers.map((header) => <th key={header}>{t(header)}</th>)}</tr></thead><tbody>{rows.map((row, index) => <tr key={`${row[0]}-${index}`}>{row.map((cell, cellIndex) => <td key={headers[cellIndex]}>{cell}</td>)}</tr>)}</tbody></table></div>;
}

function formatSourceType(sourceType: TorrentDetail['sourceType']): string {
  if (sourceType === 'torrent_file') return 'Torrent file';
  if (sourceType === 'http') return 'HTTP URL';
  if (sourceType === 'magnet') return 'Magnet link';
  return 'Unknown';
}

function formatTrackerSource(source: TorrentTracker['source']): string {
  const labels: Record<NonNullable<TorrentTracker['source']>, string> = {
    torrent: 'Torrent',
    public: 'Public tracker',
    tex: 'TEX',
    local: 'Local tracker',
    dht: 'DHT',
    pex: 'PeX',
    lsd: 'LSD',
  };
  return source === undefined ? 'Torrent' : labels[source];
}

function formatTrackerStatus(status: TorrentTracker['status']): string {
  return status.split('_').map((part) => part[0].toUpperCase() + part.slice(1)).join(' ');
}

function formatOptionalCount(value: number | null | undefined, locale: string): string {
  return value === undefined || value === null ? '—' : value.toLocaleString(locale);
}
