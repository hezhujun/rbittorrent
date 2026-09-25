'use client';
import { useI18n } from './language-provider';

import { useState } from 'react';
import { restartTorrent } from '../lib/restart-torrent';

export function RestartTorrentButton({ taskId, taskName, disabled, onPendingChange, onRestarted }: {
  taskId: string; taskName: string; disabled: boolean; onPendingChange: (pending: boolean) => void; onRestarted: () => void;
}) {
  const { t } = useI18n();
  const [restarting, setRestarting] = useState(false);
  const [error, setError] = useState<string>();
  async function restart() {
    setRestarting(true);
    setError(undefined);
    onPendingChange(true);
    try {
      await restartTorrent(taskId);
      onPendingChange(false);
      onRestarted();
    } catch (reason) {
      onPendingChange(false);
      setRestarting(false);
      setError(reason instanceof Error ? reason.message : 'Could not restart torrent');
    }
  }
  return <div className="torrent-row__action">
    <button type="button" onClick={() => void restart()} disabled={disabled || restarting} aria-label={t('Restart {name}', { name: taskName })}>
      {restarting ? t("Restarting…") : t("Restart")}
    </button>
    {error && <span role="alert">{t(error)}</span>}
  </div>;
}
