'use client';
import { useI18n } from './language-provider';

import { useEffect, useState } from 'react';
import { fetchTraffic, type TrafficTotals } from '../lib/traffic';
import { watchRequest } from '../lib/watch-request';
import { formatBytes } from '../lib/torrents';

export function RuntimeTraffic() {
  const { t } = useI18n();
  const [totals, setTotals] = useState<TrafficTotals>();
  const [offline, setOffline] = useState(false);
  useEffect(() => watchRequest(
    signal => fetchTraffic(signal),
    value => { setTotals(value); setOffline(false); },
    () => setOffline(true),
    { successDelay: 1000, failureDelay: 1000 },
  ), []);
  return (
    <section className="runtime-traffic" aria-label={t("Current service traffic")}>
      <div className="runtime-traffic__heading">
        <h2>{t("Current service run")}</h2>
        <p>{t("All tasks, including removed tasks. Resets when the service restarts.")}</p>
      </div>
      <dl className="runtime-traffic__totals">
        <div>
          <dt>{t("Total downloaded")}</dt>
          <dd>{totals ? formatBytes(totals.downloadedBytes) : '—'}</dd>
        </div>
        <div>
          <dt>{t("Total uploaded")}</dt>
          <dd>{totals ? formatBytes(totals.uploadedBytes) : '—'}</dd>
        </div>
      </dl>
      <p className="runtime-traffic__status" role="status">
        {offline
          ? (totals ? t("Connection lost; showing previous totals") : t("Traffic totals are temporarily unavailable"))
          : (totals ? t("Refreshes every second · file payload only, excluding protocol overhead") : t("Loading traffic totals…"))}
      </p>
    </section>
  );
}
