'use client';
import { useI18n } from './language-provider';
import { useEffect, useState, type ReactNode, type FormEvent } from 'react';
import { restoreBackendSelection, saveBackendSelection, setActiveBackend } from '../lib/backends';

import { setAuthToken } from '../lib/auth';

type Backend = { id: string; name: string };
export function BackendProvider({ children }: { children: ReactNode }) {
  const { t } = useI18n();
  const [backends, setBackends] = useState<Backend[]>([]);
  const [selected, setSelected] = useState('');
  const [error, setError] = useState('');
  const [name, setName] = useState('');
  const [url, setUrl] = useState('');
  const [password, setPassword] = useState('');
  const [saving, setSaving] = useState(false);
  const [notice, setNotice] = useState('');
  async function add(event: FormEvent<HTMLFormElement>) {
    event.preventDefault(); setSaving(true); setError(''); setNotice('');
    try {
      const login = await fetch('/api/v1/auth/login', {
        method: 'POST', credentials: 'omit',
        headers: { 'content-type': 'application/json', 'x-rbittorrent-backend': backends[0].id },
        body: JSON.stringify({ password }),
      });
      if (!login.ok) throw new Error(login.status === 401 ? 'Default backend login failed. Check its password.' : 'Cannot connect to the default backend. Check its address and connection.');
      const session = await login.json();
      if (!session || typeof session !== 'object' || !('token' in session) || typeof session.token !== 'string' || !('expiresInSeconds' in session) || typeof session.expiresInSeconds !== 'number') throw new Error('Invalid login response');
      setAuthToken(session.token, session.expiresInSeconds, backends[0].id);
      setPassword('');
      const response = await fetch('/api/backends', {
        method: 'POST', credentials: 'omit', headers: { 'content-type': 'application/json', authorization: `Bearer ${session.token}` },
        body: JSON.stringify({ name: name.trim(), url: url.trim() }),
      });
      const result = await response.json();
      if (!response.ok) throw new Error(result && typeof result === 'object' && 'error' in result && typeof result.error === 'string' ? result.error : 'Unable to save service');
      if (!result || typeof result !== 'object' || !('id' in result) || typeof result.id !== 'string' || !('name' in result) || typeof result.name !== 'string') throw new Error('Invalid service response');
      setBackends([...backends, { id: result.id, name: result.name }]); setName(''); setUrl('');
      setNotice('Service saved. Select it above to connect and sign in.');
    } catch (error) { setError(error instanceof Error ? error.message : 'Unable to save service'); }
    finally { setSaving(false); }
  }
  useEffect(() => {
    let cancelled = false;
    fetch('/api/backends', { cache: 'no-store', credentials: 'omit' }).then(async (response) => {
      if (!response.ok) throw new Error('Unable to load backend services');
      const entries: Backend[] = await response.json();
      if (cancelled) return;
      const id = restoreBackendSelection(entries);
      setActiveBackend(id);
      setSelected(id);
      setBackends(entries);
    }).catch(() => { if (!cancelled) setError('Unable to load backend services. Check the Web configuration and reload.'); });
    return () => { cancelled = true; };
  }, []);
  return <>
    <div className="backend-selector">
      <label>{t("Backend service")}{' '}
        <select aria-label={t("Backend service")} value={selected} disabled={!backends.length || saving} onChange={(event) => {
          try { saveBackendSelection(event.target.value); }
          catch { setError('Unable to save backend selection. Allow browser storage and try again.'); return; }
          window.location.reload();
        }}>
          {backends.map((backend) => <option key={backend.id} value={backend.id}>{backend.name}</option>)}
        </select>
      </label>
      <details>
        <summary>{t("Add backend service")}</summary>
        <form onSubmit={add} className="backend-add-form">
          <label>{t("Service name")}<input required maxLength={80} value={name} onChange={(event) => setName(event.target.value)} disabled={saving} /></label>
          <label>{t("Service URL")}<input required type="url" placeholder="https://api.example.com" maxLength={2048} value={url} onChange={(event) => setUrl(event.target.value)} disabled={saving} /></label>
          <label>{t('Management password ({name})', { name: backends[0]?.name ?? t('default backend') })}<input required type="password" autoComplete="current-password" value={password} onChange={(event) => setPassword(event.target.value)} disabled={saving} /></label>
          <p>{t("Use the default backend password to save services. Each new backend has its own login after switching.")}</p>
          <button type="submit" disabled={saving || !backends.length}>{saving ? t("Saving…") : t("Save service")}</button>
        </form>
      </details>
      {notice && <p role="status">{t(notice)}</p>}
      {error && <p role="alert">{t(error)}</p>}
    </div>
    {selected ? children : error ? <button type="button" onClick={() => window.location.reload()}>{t("Retry loading services")}</button> : <p role="status">{t("Checking access...")}</p>}
  </>;
}
