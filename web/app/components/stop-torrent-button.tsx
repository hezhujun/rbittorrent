'use client';
import { useI18n } from './language-provider';

import { useState } from 'react';
import { stopTorrent } from '../lib/stop-torrent';

export function StopTorrentButton({
  taskId,
  taskName,
  disabled,
  onPendingChange,
  onStopped,
}: {
  taskId: string;
  taskName: string;
  disabled: boolean;
  onPendingChange: (pending: boolean) => void;
  onStopped: () => void;
}) {
  const { t } = useI18n();
  const [state, setState] = useState<'idle' | 'stopping'>('idle');
  const [error, setError] = useState<string>();

  async function stop() {
    setState('stopping');
    setError(undefined);
    onPendingChange(true);
    try {
      await stopTorrent(taskId);
      onPendingChange(false);
      onStopped();
    } catch (reason) {
      onPendingChange(false);
      setState('idle');
      setError(reason instanceof Error ? reason.message : 'Could not stop torrent');
    }
  }

  return (
    <div className="torrent-row__action">
      <button
        type="button"
        onClick={() => void stop()}
        disabled={disabled || state === 'stopping'}
        aria-label={t('Stop {name}', { name: taskName })}
      >
        {state === 'stopping' ? t("Stopping…") : t("Stop")}
      </button>
      {error && <span role="alert">{t(error)}</span>}
    </div>
  );
}
