'use client';
import { useI18n } from './language-provider';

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
  const { t } = useI18n();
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
        aria-label={t(deleteFiles ? 'Remove {name} from the task list; downloaded files will be deleted' : 'Remove {name} from the task list; downloaded files are kept', { name: taskName })}
      >
        {state === 'idle' ? t("Remove") : state === 'confirming' ? t("Confirm") : t("Removing…")}
      </button>
      {state === 'confirming' && (
        <div>
          <label>
            <input type="checkbox" checked={deleteFiles} disabled={disabled}
              onChange={(event) => setDeleteFiles(event.target.checked)} />
            {t("Also delete downloaded files")}</label>
          <span>{deleteFiles ? t("Downloaded files will be permanently deleted.") : t("Downloaded files stay on disk.")}</span>
          <button type="button" onClick={() => { setState('idle'); setDeleteFiles(false); }}>{t("Cancel")}</button>
        </div>
      )}
      {error && <span role="alert">{t(error)}</span>}
    </div>
  );
}
