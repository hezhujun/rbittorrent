'use client';
import type { Message } from '../lib/i18n';
import { useStartup } from './startup-provider';
import { useI18n } from './language-provider';

import { useEffect, useState } from 'react';
import { watchRequest } from '../lib/watch-request';
import { checkServiceHealth, type ServiceHealth } from '../lib/health';
import { fetchServiceSettings, hasTransferLimits, parseRateKiB, preparePublicTrackers, updateServiceSettings } from '../lib/settings';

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
  const [limitsSupported, setLimitsSupported] = useState(false);
  const [uploadRate, setUploadRate] = useState('0');
  const [downloadRate, setDownloadRate] = useState('0');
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
        setLimitsSupported(settings !== undefined && hasTransferLimits(settings));
        setUploadRate(String((settings?.uploadLimitBytes ?? 0) / 1024));
        setDownloadRate(String((settings?.downloadLimitBytes ?? 0) / 1024));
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
              const limits = limitsSupported ? { uploadLimitBytes: parseRateKiB(uploadRate), downloadLimitBytes: parseRateKiB(downloadRate) } : undefined;
              const updated = await updateServiceSettings(prepared.trackers, maxWorkingTrackers, autoResumeInterrupted, undefined, limits);
              setPublicTrackers(updated.publicTrackers.join('\n'));
              setMaxWorkingTrackers(updated.maxWorkingTrackers);
              setAutoResumeInterrupted(updated.autoResumeInterrupted);
              setLimitsSupported(hasTransferLimits(updated));
              setUploadRate(String((updated.uploadLimitBytes ?? 0) / 1024));
              setDownloadRate(String((updated.downloadLimitBytes ?? 0) / 1024));
              window.dispatchEvent(new Event('rbittorrent:settings-updated'));
              setSettingsMessage({ key: 'Settings saved. {invalid} Tasks use up to {count} public trackers. {resume}', values: {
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
            <label><span>{t("Global download limit (KiB/s)")}</span><input type="number" min="0" max="1048576" step="any" value={downloadRate} onChange={event => setDownloadRate(event.target.value)} disabled={!limitsSupported || saving} aria-describedby="transfer-limits-help" required /></label>
            <label><span>{t("Global upload limit (KiB/s)")}</span><input type="number" min="0" max="1048576" step="any" value={uploadRate} onChange={event => setUploadRate(event.target.value)} disabled={!limitsSupported || saving} aria-describedby="transfer-limits-help" required /></label>
            <small id="transfer-limits-help">{t(limitsSupported ? "0 means unlimited. Shared by all tasks on the selected backend. Changing only these limits does not restart downloads." : "Upgrade the selected backend to configure transfer limits.")}</small>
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
