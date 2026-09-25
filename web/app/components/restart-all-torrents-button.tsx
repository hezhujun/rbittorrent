'use client';
import { useI18n } from './language-provider';

import { useState } from 'react';
import { restartAllTorrents } from '../lib/restart-all-torrents';

export function RestartAllTorrentsButton({
  disabled,
  onFailed,
  onPendingChange,
  onRestarted,
}: {
  disabled: boolean;
  onFailed: (message: string) => void;
  onPendingChange: (pending: boolean) => void;
  onRestarted: () => void;
}) {
  const { t } = useI18n();
  const [state, setState] = useState<'idle' | 'restarting'>('idle');

  async function restartAll() {
    setState('restarting');
    onPendingChange(true);
    try {
      await restartAllTorrents();
      onPendingChange(false);
      onRestarted();
    } catch (reason) {
      onPendingChange(false);
      setState('idle');
      onFailed(reason instanceof Error ? reason.message : 'Could not restart torrents');
    }
  }

  return (
    <div className="transfers__batch-action">
      <button
        type="button"
        onClick={() => void restartAll()}
        disabled={disabled || state === 'restarting'}
      >
        {state === 'restarting' ? t("Restarting…") : t("Restart interrupted")}
      </button>
    </div>
  );
}
