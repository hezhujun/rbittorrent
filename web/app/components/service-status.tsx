'use client';

import { useCallback, useEffect, useState } from 'react';
import { checkServiceHealth, type ServiceHealth } from '../lib/health';
import { fetchServiceSettings } from '../lib/settings';

const statusCopy = {
  checking: ['Checking local service', 'Connecting to rbittorrent', 'Waiting for a response from the Rust service.'],
  online: ['Service online', 'Your torrent engine is ready', 'The Web console can reach the local rbittorrent API.'],
  offline: ['Service offline', 'Start the Rust service to continue', 'No valid health response was received from 127.0.0.1:3000.'],
} satisfies Record<ServiceHealth, readonly [string, string, string]>;

export function ServiceStatus() {
  const [status, setStatus] = useState<ServiceHealth>('checking');
  const [downloadDirectory, setDownloadDirectory] = useState<string>();
  const refresh = useCallback(async () => {
    setStatus('checking');
    setDownloadDirectory(undefined);
    const nextStatus = await checkServiceHealth();
    setStatus(nextStatus);
    if (nextStatus === 'online') {
      setDownloadDirectory((await fetchServiceSettings().catch(() => undefined))?.downloadDirectory);
    }
  }, []);

  useEffect(() => {
    let active = true;
    void checkServiceHealth().then(async (result) => {
      if (!active) return;
      setStatus(result);
      if (result === 'online') {
        const settings = await fetchServiceSettings().catch(() => undefined);
        if (active) setDownloadDirectory(settings?.downloadDirectory);
      }
    });
    return () => {
      active = false;
    };
  }, []);
  const [eyebrow, title, detail] = statusCopy[status];

  return (
    <section id="service-settings" className={`status-card status-card--${status}`} aria-live="polite">
      <div className="status-card__signal" aria-hidden="true"><span /><span /><span /></div>
      <div className="status-card__copy">
        <p className="eyebrow">{eyebrow}</p>
        <h1>{title}</h1>
        <p className="status-card__detail">{detail}</p>
        {status === 'online' && downloadDirectory && (
          <p className="status-card__directory"><span>Downloads</span><code>{downloadDirectory}</code></p>
        )}
      </div>
      <div className="status-card__meta">
        <span className="status-pill"><i aria-hidden="true" />{status}</span>
        <button type="button" onClick={() => void refresh()} disabled={status === 'checking'}>Check again</button>
      </div>
    </section>
  );
}
