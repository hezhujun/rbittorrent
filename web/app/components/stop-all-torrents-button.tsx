'use client';

import { useState } from 'react';
import { stopAllTorrents } from '../lib/stop-all-torrents';

export function StopAllTorrentsButton({
  disabled,
  onFailed,
  onPendingChange,
  onStopped,
}: {
  disabled: boolean;
  onFailed: (message: string) => void;
  onPendingChange: (pending: boolean) => void;
  onStopped: () => void;
}) {
  const [state, setState] = useState<'idle' | 'stopping'>('idle');

  async function stopAll() {
    setState('stopping');
    onPendingChange(true);
    try {
      await stopAllTorrents();
      onPendingChange(false);
      onStopped();
    } catch (reason) {
      onPendingChange(false);
      setState('idle');
      onFailed(reason instanceof Error ? reason.message : 'Could not stop torrents');
    }
  }

  return (
    <div className="transfers__batch-action">
      <button
        type="button"
        onClick={() => void stopAll()}
        disabled={disabled || state === 'stopping'}
      >
        {state === 'stopping' ? 'Stopping all…' : 'Stop all'}
      </button>
    </div>
  );
}
