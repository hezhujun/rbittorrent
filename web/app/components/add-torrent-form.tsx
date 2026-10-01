'use client';
import { useStartup } from './startup-provider';
import { useI18n } from './language-provider';

import { ChangeEvent, FormEvent, useRef, useState } from 'react';
import { addTorrent, hasTorrentSource } from '../lib/add-torrent';
import { uploadTorrent, validateTorrentFile } from '../lib/upload-torrent';

type SubmissionState =
  | { kind: 'idle' }
  | { kind: 'submitting'; mode: 'source' | 'file' }
  | { kind: 'success'; taskId: string }
  | { kind: 'error'; message: string };

export function AddTorrentForm({
  onAdded,
  onSubmissionPendingChange,
}: {
  onAdded: () => void;
  onSubmissionPendingChange: (pending: boolean) => void;
}) {
  const { t } = useI18n();
  const { mutationsBlocked } = useStartup();
  const [source, setSource] = useState('');
  const [file, setFile] = useState<File>();
  const fileInput = useRef<HTMLInputElement>(null);
  const [state, setState] = useState<SubmissionState>({ kind: 'idle' });

  async function submit(event: FormEvent<HTMLFormElement>) {
    event.preventDefault();
    if (mutationsBlocked || state.kind === 'submitting') return;
    setState({ kind: 'submitting', mode: 'source' });
    onSubmissionPendingChange(true);
    try {
      const taskId = await addTorrent(source);
      setSource('');
      setState({ kind: 'success', taskId });
      onAdded();
    } catch (error) {
      const message = error instanceof Error ? error.message : 'Could not add torrent';
      setState({
        kind: 'error',
        message,
      });
    } finally {
      onSubmissionPendingChange(false);
    }
  }

  async function upload() {
    if (mutationsBlocked || state.kind === 'submitting') return;
    if (!file) {
      setState({ kind: 'error', message: 'Choose a .torrent file' });
      return;
    }
    setState({ kind: 'submitting', mode: 'file' });
    onSubmissionPendingChange(true);
    try {
      const taskId = await uploadTorrent(file);
      setFile(undefined);
      if (fileInput.current) fileInput.current.value = '';
      setState({ kind: 'success', taskId });
      onAdded();
    } catch (error) {
      const message = error instanceof Error ? error.message : 'Could not upload torrent';
      setState({ kind: 'error', message });
    } finally {
      onSubmissionPendingChange(false);
    }
  }

  function chooseFile(event: ChangeEvent<HTMLInputElement>) {
    const selectedFile = event.currentTarget.files?.[0];
    if (!selectedFile) {
      setFile(undefined);
      return;
    }
    try {
      validateTorrentFile(selectedFile);
      setFile(selectedFile);
      setState({ kind: 'idle' });
    } catch (error) {
      setFile(undefined);
      event.currentTarget.value = '';
      setState({
        kind: 'error',
        message: error instanceof Error ? error.message : 'Could not read torrent file',
      });
    }
  }

  return (
    <section className="add-torrent" aria-labelledby="add-torrent-title">
      <div className="add-torrent__copy">
        <p className="eyebrow">{t("New transfer")}</p>
        <h2 id="add-torrent-title">{t("Add a torrent source")}</h2>
        <p>{t("Paste a magnet link, HTTP URL, or a .torrent path readable by the local service.")}</p>
      </div>
      <form onSubmit={(event) => void submit(event)}>
        <label htmlFor="torrent-source">{t("Torrent source")}</label>
        <div className="add-torrent__controls">
          <input
            id="torrent-source"
            name="source"
            type="text"
            value={source}
            onChange={(event) => setSource(event.target.value)}
            placeholder="magnet:?xt=urn:btih:…"
            autoComplete="off"
            disabled={state.kind === 'submitting'}
          />
          <button
            type="submit"
            disabled={mutationsBlocked || state.kind === 'submitting' || !hasTorrentSource(source)}
          >
            {state.kind === 'submitting' && state.mode === 'source' ? t("Adding…") : t("Add torrent")}
          </button>
        </div>
        <div className="torrent-upload">
          <span>{file ? file.name : t("or upload a local file")}</span>
          <label htmlFor="torrent-file">{t("Choose .torrent")}</label>
          <input
            ref={fileInput}
            id="torrent-file"
            type="file"
            accept=".torrent,application/x-bittorrent"
            onChange={chooseFile}
            disabled={state.kind === 'submitting'}
          />
          <button
            type="button"
            onClick={() => void upload()}
            disabled={mutationsBlocked || state.kind === 'submitting' || !file}
          >
            {state.kind === 'submitting' && state.mode === 'file' ? t("Uploading…") : t("Upload file")}
          </button>
        </div>
        <div className="add-torrent__feedback" aria-live="polite">
          {state.kind === 'success' && <>{t("Task added: ")}<code>{state.taskId}</code></>}
          {state.kind === 'error' && <span>{t(state.message)}</span>}
        </div>
      </form>
    </section>
  );
}
