'use client';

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
        aria-label={`Stop ${taskName}`}
      >
        {state === 'stopping' ? 'Stopping…' : 'Stop'}
      </button>
      {error && <span role="alert">{error}</span>}
    </div>
  );
}
