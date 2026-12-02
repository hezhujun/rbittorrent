'use client';
import type { Message } from '../lib/i18n';
import { useStartup } from './startup-provider';
import { useI18n } from './language-provider';
import { useEffect, useRef, useState } from 'react';
import { fetchDiscovery, fetchDiscoveryDetail, updateDiscovery, downloadDiscovery, discoveryMagnetLink, type DiscoverySnapshot, type DiscoveryDetail } from '../lib/discovery';
import { formatBytes } from '../lib/torrents';
import { fetchCollectorOptions, updateCollectorOptions, type CollectorOptions } from '../lib/discovery';
import { watchRequest } from '../lib/watch-request';
import { watchDiscovery } from '../lib/watch-discovery';
import { copyText } from '../lib/clipboard';
import { DiscoveryTrackerStats } from './discovery-tracker-stats';

export function DiscoveryPanel({ onAdded }: { onAdded?: () => void }) {
  const { t, locale } = useI18n();
  const { mutationsBlocked } = useStartup();
  const [result, setResult] = useState<{ key: string; value?: DiscoverySnapshot; error?: string }>();
  const [options, setOptions] = useState<CollectorOptions>();
  const [offline, setOffline] = useState(false);
  const [error, setError] = useState('');
  const [message, setMessage] = useState<Message>('');
  const [search, setSearch] = useState('');
  const [query, setQuery] = useState('');
  const [offset, setOffset] = useState(0);
  const [reload, setReload] = useState(0);
  const [pending, setPending] = useState(false);
  const [detail, setDetail] = useState<DiscoveryDetail>();
  const [detailPending, setDetailPending] = useState(false);
  const [detailId, setDetailId] = useState<string>();
  const [copyStatus, setCopyStatus] = useState<{ id: string; result: 'copied' | 'failed' }>();
  const generation = useRef(0);
  const requestKey = JSON.stringify([query, offset, reload]);
  const snapshot = result?.key === requestKey ? result.value : undefined;
  const loading = result?.key !== requestKey;
  const submitting = loading && search.trim() === query && offset === 0;
  const searchError = result?.key === requestKey ? result.error : undefined;
  useEffect(() => watchDiscovery(
    signal => fetchDiscovery(query, offset, undefined, signal),
    value => { setResult({ key: requestKey, value }); setOffline(false); },
    error => { setResult({ key: requestKey, error: error instanceof Error ? error.message : 'Discovery request failed' }); setOffline(true); },
  ), [query, offset, requestKey]);
  // Settings failures must not discard successful search results.
  useEffect(() => watchRequest(
    signal => fetchCollectorOptions(undefined, signal),
    setOptions,
    () => setError('Could not load collector settings'),
  ), [reload]);
  useEffect(() => () => { generation.current++; }, []);
  async function mutate(action: () => Promise<void>, stoppingCollector = false, reloadAfter = true) {
    if (mutationsBlocked && !stoppingCollector || pending) return;
    setPending(true); setError(''); setMessage('');
    try { await action(); if (reloadAfter) setReload(value => value + 1); }
    catch (error) { setError(error instanceof Error ? error.message : 'Discovery request failed'); }
    finally { setPending(false); }
  }
  async function showDetail(id: string, fileOffset = 0) {
    const current = ++generation.current;
    setDetailId(id); setDetailPending(true); setError('');
    try { const value = await fetchDiscoveryDetail(id, fileOffset); if (current === generation.current) setDetail(value); }
    catch (error) { if (current === generation.current) setError(error instanceof Error ? error.message : 'Could not load details'); }
    finally { if (current === generation.current) setDetailPending(false); }
  }
  const readUnavailable = pending || offline || !snapshot;
  const disabled = mutationsBlocked || readUnavailable;
  return <section id="discovery" className="discovery-panel" aria-labelledby="discovery-title">
    <div className="discovery-heading"><div><p className="eyebrow">{t("DHT catalogue")}</p><h2 id="discovery-title">{t("Discover torrents")}</h2></div>
      <button disabled={readUnavailable || mutationsBlocked && !snapshot?.status.enabled} onClick={() => void mutate(async () => { await updateDiscovery(!snapshot!.status.enabled); }, snapshot?.status.enabled === true)}>
        {pending ? t("Saving…") : snapshot?.status.enabled ? t("Stop collector") : t("Start collector")}
      </button>
    </div>
    {options && <fieldset className="discovery-options" disabled={disabled}><legend>{t("Collection sources")}</legend>
      {([['dhtSniff', 'DHT observations'], ['metadataFetch', 'Fetch metadata'], ['lsd', 'Local discovery (IPv4 LAN)'], ['pex', 'Peer exchange'], ['publicTracker', 'Public Tracker (verified public hashes)']] as const).map(([key, label]) =>
        <label key={key}><input type="checkbox" checked={options[key]} onChange={event => { const next = { ...options, [key]: event.target.checked }; void mutate(async () => { await updateCollectorOptions(next); setOptions(next); }); }} />{t(label)}</label>
      )}
    </fieldset>}
    {options && <CollectorLimits key={JSON.stringify(options)} options={options} disabled={disabled} onSave={next => mutate(async () => { await updateCollectorOptions(next); setOptions(next); })} />}
    {searchError && <p role="alert">{t("Search failed")}: {t(searchError)}</p>}
    {snapshot && <p className="discovery-stats">{snapshot.status.enabled ? t("Running") : t("Stopped")} · {snapshot.page.total} {t("matching records · ")}{snapshot.status.active} {t("metadata jobs · ")}{snapshot.status.dropped} {t("dropped observations · UDP ")}{snapshot.status.udpAddress || t("Not listening")}</p>}
    {snapshot && <div className="discovery-diagnostics">
      <p>{t("Good routing nodes: ")}{snapshot.status.goodNodes} {t("· Latest response from retained nodes: ")}{snapshot.status.lastRoutingResponseAt === null ? t("None recorded") : new Date(snapshot.status.lastRoutingResponseAt * 1000).toLocaleString(locale)}</p>
      <p>{t("Bootstrap attempt: ")}{t({ not_started: 'Not started', running: 'In progress', succeeded: 'Completed', failed: 'Incomplete — no successful iterative response', timed_out: 'Incomplete — overall time budget exhausted' }[snapshot.status.bootstrap.outcome])}{['failed', 'timed_out'].includes(snapshot.status.bootstrap.outcome) && t(". Retrying in five minutes.")}</p>
      <p>{t("Routing evidence and bootstrap results are independent; neither guarantees current Internet reachability.")}</p>
      {snapshot.status.bootstrap.steps.length > 0 && <details><summary>{t("Bootstrap diagnostics")}</summary>
        <ul>{snapshot.status.bootstrap.steps.map((step, index) => <li key={index}>
          {t({ dns: 'DNS / address resolution', entry_query: 'Entry query', lookup: 'Iterative lookup' }[step.stage])}{step.endpoint && ` · ${step.endpoint}`} · {t(step.outcome.replaceAll('_', ' '))} · {step.elapsedMs} {t("ms")}{step.error && ` · ${step.error}`}
        </li>)}</ul>
      </details>}
    </div>}
    {snapshot?.status.error && <p role="status">{snapshot.status.error}</p>}
    <form className="discovery-search" onSubmit={event => { event.preventDefault(); if (submitting) return; setQuery(search.trim()); setOffset(0); setReload(value => value + 1); }}>
      <label htmlFor="discovery-search">{t("Search name or hash")}</label><input id="discovery-search" maxLength={256} value={search} onChange={event => setSearch(event.target.value)} />
      <button type="submit" disabled={submitting} aria-busy={submitting}>{submitting && <span className="discovery-spinner" aria-hidden="true" />}{t(submitting ? "Searching…" : "Search")}</button>
      <button type="button" disabled={loading} aria-busy={loading} onClick={() => setReload(value => value + 1)}>{t("Refresh")}</button>
    </form>
    {error && <p role="alert">{t(error)}</p>}{message && <p role="status">{t(message)}</p>}
    {loading && <div className="discovery-loading" role="status" aria-live="polite"><span className="discovery-spinner" aria-hidden="true" /><div><strong>{t(query ? "Searching…" : "Loading discovery…")}</strong><p>{t("Waiting for the catalogue to respond. Please wait.")}</p></div></div>}
    {snapshot && <p role="status">{t("The list does not refresh automatically. Press Refresh to update.")}</p>}
    {snapshot?.page.items.length === 0 && <p>{t(query ? "No matching torrents" : "No matching observations yet. Incoming DHT traffic depends on UDP reachability and routing; a single node sees only part of the network.")}</p>}
    <ul className="discovery-list">{snapshot?.page.items.map(item => <li key={item.id}>
      <div className="discovery-row"><div><strong>{item.name ?? t("Metadata not resolved")}</strong><code>{item.id}</code>
        <small>{item.version} · {item.status === 'ready' ? t('{size} · {count} files', { size: formatBytes(item.totalBytes!), count: item.fileCount ?? 0 }) : t(item.status.replaceAll('_', ' '))} · {item.observations} {t("observations · ")}{t(item.source)}</small>
        <small>{t("Last seen ")}{new Date(item.lastSeen * 1000).toLocaleString(locale)}{item.nextRetryAt > 0 ? t(' · Retry {time}', { time: new Date(item.nextRetryAt * 1000).toLocaleString(locale) }) : ''}</small>
      </div>
      <div className="discovery-actions"><button disabled={detailPending} aria-expanded={detailId === item.id} onClick={() => void showDetail(item.id)}>{t("Details")}</button>
        <button disabled={discoveryMagnetLink(item) === undefined} onClick={() => void copyText(discoveryMagnetLink(item)!).then(
          () => setCopyStatus({ id: item.id, result: 'copied' }),
          () => setCopyStatus({ id: item.id, result: 'failed' }),
        )}>{t("Copy magnet")}</button>
        {copyStatus?.id === item.id && <span role="status">{copyStatus.result === 'copied' ? t("Magnet copied") : t("Copy failed")}</span>}
        <button disabled={disabled || item.status !== 'ready'} onClick={() => void mutate(async () => { await downloadDiscovery(item.id); onAdded?.(); setMessage({ key: 'Added {name} to downloads', values: { name: item.name ?? item.id } }); }, false, false)}>{t("Add download")}</button></div>
      </div>
    {detailPending && detailId === item.id && <p role="status">{t("Loading files…")}</p>}
    {detail && detailId === item.id && detail.torrent.id === item.id && <div className="discovery-detail" id={`discovery-detail-${item.id}`}><div className="discovery-heading"><h3>{detail.torrent.name ?? detail.torrent.id}</h3><button onClick={() => { generation.current++; setDetail(undefined); setDetailId(undefined); setDetailPending(false); }}>{t("Close details")}</button></div>
      <p>{t("First seen ")}{new Date(detail.torrent.firstSeen * 1000).toLocaleString(locale)} · {detail.torrent.attempts} {t("collection attempts")}</p>
      {detail.torrent.v1Hash && <p>{t("SHA-1 ")}<code>{detail.torrent.v1Hash}</code></p>}
      {detail.torrent.v2Hash && <p>{t("SHA-256 ")}<code>{detail.torrent.v2Hash}</code></p>}
      {detail.torrent.error && <p>{detail.torrent.error}</p>}
      <DiscoveryTrackerStats key={detail.torrent.id} id={detail.torrent.id} />
      <ul>{detail.files.map((file, index) => <li key={index}><span>{file.path}</span><span>{formatBytes(file.length)}</span></li>)}</ul>
      {detail.torrent.fileCount > 100 && <div className="discovery-actions"><button disabled={detailPending || detail.fileOffset === 0} onClick={() => void showDetail(detail.torrent.id, Math.max(0, detail.fileOffset - 100))}>{t("Previous files")}</button><button disabled={detailPending || detail.fileOffset + 100 >= detail.torrent.fileCount} onClick={() => void showDetail(detail.torrent.id, detail.fileOffset + 100)}>{t("Next files")}</button></div>}
    </div>}
    </li>)}</ul>
    {snapshot && <div className="discovery-actions"><button disabled={offset === 0} onClick={() => setOffset(value => Math.max(0, value - 50))}>{t("Previous")}</button><span>{t('{start}–{end} of {total}', { start: snapshot.page.total === 0 ? 0 : snapshot.page.offset + 1, end: snapshot.page.offset + snapshot.page.items.length, total: snapshot.page.total })}</span><button disabled={offset + 50 >= snapshot.page.total} onClick={() => setOffset(value => value + 50)}>{t("Next")}</button></div>}

  </section>;
}

function CollectorLimits({ options, disabled, onSave }: { options: CollectorOptions; disabled: boolean; onSave: (options: CollectorOptions) => Promise<void> }) {
  const { t } = useI18n();
  const [unlimited, setUnlimited] = useState(options.metadataStorageBytes === null);
  return <form onSubmit={event => {
    event.preventDefault();
    if (disabled) return;
    const values = new FormData(event.currentTarget);
    void onSave({ ...options, maxMetadataBytes: Number(values.get('maxMetadataBytes')),
      metadataStorageBytes: unlimited ? null : Number(values.get('metadataStorageBytes')),
      failedRetentionDays: 2 });
  }}><fieldset className="discovery-limits" disabled={disabled}><legend>{t("Collection storage")}</legend>
    <label>{t("Maximum metadata bytes")}<input name="maxMetadataBytes" type="number" min="1" max="268435456" step="1" required defaultValue={options.maxMetadataBytes} /></label>
    <label><input type="checkbox" checked={unlimited} onChange={event => setUnlimited(event.target.checked)} />{t("Unlimited metadata storage")}</label>
    <label>{t("Metadata storage quota (bytes)")}<input name="metadataStorageBytes" type="number" min="1" max={Number.MAX_SAFE_INTEGER} step="1" required disabled={unlimited} defaultValue={options.metadataStorageBytes ?? ''} /></label>
    <p>{t("Records without metadata are deleted 2 days after first discovery. Repeated observations do not extend this period. Ready records are retained.")}</p>
    <button type="submit">{t("Save limits")}</button>
  </fieldset></form>;
}
