'use client';

import { useState } from 'react';
import { removeTorrent } from '../lib/remove-torrent';

export function RemoveTorrentButton({
  taskId,
  taskName,
  disabled,
  onPendingChange,
  onRemoved,
}: {
  taskId: string;
  taskName: string;
  disabled: boolean;
  onPendingChange: (pending: boolean) => void;
  onRemoved: () => void;
}) {
  const [state, setState] = useState<'idle' | 'confirming' | 'removing'>('idle');
  const [deleteFiles, setDeleteFiles] = useState(false);
  const [error, setError] = useState<string>();

  async function remove() {
    if (state === 'idle') {
      setState('confirming');
      return;
    }
    setState('removing');
    setError(undefined);
    onPendingChange(true);
    try {
      await removeTorrent(taskId, undefined, deleteFiles);
      onPendingChange(false);
      onRemoved();
    } catch (reason) {
      onPendingChange(false);
      setState('idle');
      setError(reason instanceof Error ? reason.message : 'Could not remove task');
    }
  }

  return (
    <div className="torrent-row__action torrent-row__action--remove">
      <button
        type="button"
        onClick={() => void remove()}
        disabled={disabled || state === 'removing'}
        aria-label={`Remove ${taskName} from the task list; ${deleteFiles ? 'downloaded files will be deleted' : 'downloaded files are kept'}`}
      >
        {state === 'idle' ? 'Remove' : state === 'confirming' ? 'Confirm' : 'Removing…'}
      </button>
      {state === 'confirming' && (
        <div>
          <label>
            <input type="checkbox" checked={deleteFiles} disabled={disabled}
              onChange={(event) => setDeleteFiles(event.target.checked)} />
            Also delete downloaded files
          </label>
          <span>{deleteFiles ? 'Downloaded files will be permanently deleted.' : 'Downloaded files stay on disk.'}</span>
          <button type="button" onClick={() => { setState('idle'); setDeleteFiles(false); }}>Cancel</button>
        </div>
      )}
      {error && <span role="alert">{error}</span>}
    </div>
  );
}
