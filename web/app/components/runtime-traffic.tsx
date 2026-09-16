'use client';

import { useEffect, useState } from 'react';
import { fetchTraffic, type TrafficTotals } from '../lib/traffic';
import { formatBytes } from '../lib/torrents';

export function RuntimeTraffic() {
  const [totals, setTotals] = useState<TrafficTotals>();
  const [offline, setOffline] = useState(false);
  useEffect(() => {
    const controller = new AbortController();
    let timer: ReturnType<typeof setTimeout> | undefined;
    const load = async () => {
      try {
        const value = await fetchTraffic(controller.signal);
        if (controller.signal.aborted) return;
        setTotals(value);
        setOffline(false);
      } catch {
        if (controller.signal.aborted) return;
        setOffline(true);
      }
      timer = setTimeout(() => void load(), 1_000);
    };
    void load();
    return () => { controller.abort(); if (timer !== undefined) clearTimeout(timer); };
  }, []);
  return (
    <p className="runtime-traffic">
      Since service start · Downloaded {totals ? formatBytes(totals.downloadedBytes) : '—'}
      {' · '}Uploaded {totals ? formatBytes(totals.uploadedBytes) : '—'}
      {offline && ' · Offline (last snapshot)'}
    </p>
  );
}
