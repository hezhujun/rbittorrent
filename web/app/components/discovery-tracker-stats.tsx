'use client';
import { useEffect, useState } from 'react';
import { fetchDiscoveryTrackerStats, type TrackerStats } from '../lib/discovery';
import { watchRequest } from '../lib/watch-request';
import { useI18n } from './language-provider';

const reasons: Record<TrackerStats['status'], string> = {
  ok: '', unknown: 'No Tracker returned a usable count.',
  disabled: 'Enable Public Tracker in collector settings to query counts.',
  private: 'Public Trackers are not queried for private torrents.',
  metadata_unavailable: 'Verified metadata is required to query public Trackers.',
  no_trackers: 'No supported public Trackers are configured.',
  busy: 'Tracker queries are busy. Try again shortly.',
};

export function TrackerStatsView({ stats, loading, failed }: { stats?: TrackerStats; loading: boolean; failed: boolean }) {
  const { t, locale } = useI18n();
  return <div aria-live="polite">
    <p>{t('Tracker seeders')}: <strong>{loading ? t('Checking…') : stats?.seeders == null ? t('Unknown') : stats.seeders.toLocaleString(locale)}</strong></p>
    {!loading && stats?.source && <p>{t('Source')}: <code>{stats.source}</code>{stats.leechers !== null && <> · {t('Tracker leechers')}: {stats.leechers.toLocaleString(locale)}</>}</p>}
    {!loading && stats?.checkedAt != null && <p>{t('Checked at')}: {new Date(stats.checkedAt * 1000).toLocaleString(locale)}</p>}
    {!loading && stats && reasons[stats.status] && <p>{t(reasons[stats.status])}</p>}
    {!loading && failed && <p>{t('Could not query Tracker statistics.')}</p>}
    <small>{t('Highest count reported by queried Trackers; not a global total or a connectivity guarantee. Successful results are cached for 5 minutes; failed queries for 1 minute.')}</small>
  </div>;
}

export function DiscoveryTrackerStats({ id }: { id: string }) {
  const { t } = useI18n();
  const [reload, setReload] = useState(0);
  const [result, setResult] = useState<{ key: string; stats?: TrackerStats; failed: boolean }>();
  const key = `${id}:${reload}`;
  const loading = result?.key !== key;
  useEffect(() => watchRequest(
    signal => fetchDiscoveryTrackerStats(id, undefined, signal),
    stats => setResult({ key, stats, failed: false }),
    () => setResult({ key, failed: true }),
  ), [id, key]);
  return <section aria-label={t('Tracker statistics')}>
    <TrackerStatsView stats={loading ? undefined : result?.stats} loading={loading} failed={!loading && !!result?.failed} />
    <button disabled={loading} onClick={() => setReload(value => value + 1)}>{t('Check Tracker statistics')}</button>
  </section>;
}
