'use client';
import type { Message } from '../lib/i18n';
import { useStartup } from './startup-provider';
import { useI18n } from './language-provider';

import { useEffect, useState } from 'react';
import { watchRequest } from '../lib/watch-request';
import { checkServiceHealth, type ServiceHealth } from '../lib/health';
import { fetchServiceSettings, preparePublicTrackers, updateServiceSettings } from '../lib/settings';

const statusCopy = {
  checking: ['Checking selected service', 'Connecting to rbittorrent', 'Waiting for a response from the Rust service.'],
  online: ['Service online', 'Your torrent engine is ready', 'The Web console can reach the selected rbittorrent API.'],
  offline: ['Service offline', 'Cannot connect to the selected backend', 'Check the service address and network connection, or select another backend above.'],
} satisfies Record<ServiceHealth, readonly [string, string, string]>;

export function ServiceStatus() {
  const { t } = useI18n();
  const startup = useStartup();
  const [status, setStatus] = useState<ServiceHealth>('checking');
  const [downloadDirectory, setDownloadDirectory] = useState<string>();
  const [publicTrackers, setPublicTrackers] = useState('');
  const [maxWorkingTrackers, setMaxWorkingTrackers] = useState(32);
  const [autoResumeInterrupted, setAutoResumeInterrupted] = useState(true);
  const [saving, setSaving] = useState(false);
  const [settingsMessage, setSettingsMessage] = useState<Message>();
  const [refreshKey, setRefreshKey] = useState(0);
  function refresh() {
    setStatus('checking');
    setDownloadDirectory(undefined);
    setRefreshKey(value => value + 1);
  }

  useEffect(() => watchRequest(
    async signal => {
      const status = await checkServiceHealth(undefined, signal);
      const settings = status === 'online' && !signal.aborted
        ? await fetchServiceSettings(undefined, signal).catch(() => undefined)
        : undefined;
      return { status, settings };
    },
    ({ status, settings }) => {
      setStatus(status);
      if (status === 'online') {
        setDownloadDirectory(settings?.downloadDirectory);
        setPublicTrackers(settings?.publicTrackers.join('\n') ?? '');
        setMaxWorkingTrackers(settings?.maxWorkingTrackers ?? 32);
        setAutoResumeInterrupted(settings?.autoResumeInterrupted ?? true);
      }
    },
    () => setStatus('offline'),
  ), [refreshKey]);
  const [eyebrow, title, detail] = statusCopy[status];

  return (
    <section id="service-settings" className={`status-card status-card--${status}`} aria-live="polite">
      <div className="status-card__signal" aria-hidden="true"><span /><span /><span /></div>
      <div className="status-card__copy">
        <p className="eyebrow">{t(eyebrow)}</p>
        <h1>{t(status === 'online' && startup.snapshot?.phase === 'recovering' ? 'Service online · recovering tasks' : title)}</h1>
        <p className="status-card__detail">{t(detail)}</p>
        {status === 'online' && downloadDirectory && (
          <><p className="status-card__directory"><span>{t("Downloads")}</span><code>{downloadDirectory}</code></p>
          <form className="tracker-settings" onSubmit={async (event) => {
            event.preventDefault(); if (startup.mutationsBlocked || saving) return; setSaving(true); setSettingsMessage(undefined);
            try {
              const prepared = preparePublicTrackers(publicTrackers.split('\n'));
              const updated = await updateServiceSettings(prepared.trackers, maxWorkingTrackers, autoResumeInterrupted);
              setPublicTrackers(updated.publicTrackers.join('\n'));
              setMaxWorkingTrackers(updated.maxWorkingTrackers);
              setAutoResumeInterrupted(updated.autoResumeInterrupted);
              window.dispatchEvent(new Event('rbittorrent:settings-updated'));
              setSettingsMessage({ key: 'Settings saved. {invalid} Active tasks were refreshed and now use up to {count} public trackers. {resume}', values: {
                invalid: prepared.invalidCount > 0 ? { key: '{count} unsupported or invalid trackers were omitted.', values: { count: prepared.invalidCount } } : '',
                count: updated.maxWorkingTrackers,
                resume: { key: updated.autoResumeInterrupted ? 'Tasks not stopped by you will resume when the service starts.' : 'Tasks will remain stopped when the service starts.' },
              } });
            } catch (error) { setSettingsMessage(error instanceof Error ? error.message : 'Could not save settings'); }
            finally { setSaving(false); }
          }}>
            <label><span>{t("Public trackers · one URL per line")}</span><textarea rows={4} value={publicTrackers} onChange={(event) => setPublicTrackers(event.target.value)} placeholder="udp://tracker.example:6969/announce" /></label>
            <label><span>{t("Maximum working trackers per task")}</span><input type="number" min="1" step="1" value={maxWorkingTrackers} onChange={(event) => setMaxWorkingTrackers(event.currentTarget.valueAsNumber)} required /></label>
            <label className="tracker-settings__toggle"><input type="checkbox" checked={autoResumeInterrupted} onChange={(event) => setAutoResumeInterrupted(event.target.checked)} /><span>{t("Resume tasks on service startup unless stopped by you")}</span></label>
            <button type="submit" disabled={saving || startup.mutationsBlocked}>{saving ? t("Saving…") : t("Save settings")}</button>
            {settingsMessage && <small role="status">{t(settingsMessage)}</small>}
          </form></>
        )}
      </div>
      <div className="status-card__meta">
        <span className="status-pill"><i aria-hidden="true" />{t(status)}</span>
        <button type="button" onClick={() => void refresh()} disabled={status === 'checking'}>{t("Check again")}</button>
      </div>
    </section>
  );
}
