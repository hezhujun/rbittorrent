'use client';
import { useI18n } from './language-provider';

import { FormEvent, ReactNode, useEffect, useReducer, useState } from 'react';
import { clearAuthToken, fetchAuthStatus, getAuthToken, login } from '../lib/auth';

import { accessState } from '../lib/access-state';

type AuthGateProps = {
  children: ReactNode;
};

export function AuthGate({ children }: AuthGateProps) {
  const { t } = useI18n();
  const [state, dispatch] = useReducer(accessState, 'checking');
  const [unavailable, setUnavailable] = useState(false);
  const [retry, setRetry] = useState(0);
  const [password, setPassword] = useState('');
  const [message, setMessage] = useState<string>();
  const [submitting, setSubmitting] = useState(false);

  useEffect(() => {
    let cancelled = false;
    const controller = new AbortController();
    let timer: ReturnType<typeof setTimeout>;
    async function check() {
      try {
        const status = await fetchAuthStatus(undefined, controller.signal);
        if (cancelled) return;
        setUnavailable(false);
        dispatch({ type: 'available', enabled: status.enabled, hasToken: Boolean(getAuthToken()) });
      } catch {
        if (cancelled) return;
        setUnavailable(true);
        dispatch({ type: 'unavailable' });
      } finally {
        if (!cancelled) timer = setTimeout(() => void check(), 5000);
      }
    }
    void check();
    const requireAuth = () => {
      clearAuthToken();
      dispatch({ type: 'unauthorized' });
      setMessage('Session expired. Log in again.');
    };
    window.addEventListener('rbittorrent:auth-required', requireAuth);
    return () => {
      cancelled = true;
      controller.abort();
      clearTimeout(timer);
      window.removeEventListener('rbittorrent:auth-required', requireAuth);
    };
  }, [retry]);

  async function submit(event: FormEvent<HTMLFormElement>) {
    event.preventDefault();
    const trimmed = password.trim();
    if (!trimmed) return;
    setSubmitting(true);
    setMessage(undefined);
    try {
      await login(trimmed);
      setPassword('');
      setUnavailable(false);
      dispatch({ type: 'available', enabled: true, hasToken: true });
    } catch (error) {
      setMessage(error instanceof Error ? error.message : 'Login failed');
    } finally {
      setSubmitting(false);
    }
  }

  if (state === 'checking') {
    return <p className="auth-card" role="status">{t("Checking access...")}</p>;
  }
  const connectionNotice = <section className="auth-card backend-connection-error" role="alert">
    <h2>{t("Cannot connect to the selected backend")}</h2>
    <p>{t("The service may be offline, its address may be incorrect, or it may be unreachable from the Web server.")}</p>
    {state === 'open' && <p>{t("Previously loaded data may be out of date. An operation already sent may still complete on the backend.")}</p>}
    <p>{t("Choose another Backend service above, or retry. The connection is checked automatically.")}</p>
    <button type="button" onClick={() => { dispatch({ type: 'retry' }); setRetry((value) => value + 1); }}>{t("Retry connection")}</button>
  </section>;
  if (state === 'unavailable') return connectionNotice;
  if (state === 'open') return <>{unavailable && connectionNotice}<div hidden={unavailable}>{children}</div></>;
  return (
    <section className="auth-card" aria-labelledby="login-title">
      <div>
        <p className="eyebrow">{t("Private console")}</p>
        <h1 id="login-title">{t("Sign in to rbittorrent")}</h1>
        <p>{t("Enter the service password to manage downloads from this browser.")}</p>
      </div>
      <form onSubmit={submit}>
        <label>
          <span>{t("Password")}</span>
          <input
            type="password"
            value={password}
            autoComplete="current-password"
            onChange={(event) => setPassword(event.target.value)}
            disabled={submitting}
          />
        </label>
        <button type="submit" disabled={submitting || password.trim() === ''}>
          {submitting ? t("Signing in...") : t("Sign in")}
        </button>
      </form>
      {message && <p className="auth-card__error" role="alert">{t(message)}</p>}
    </section>
  );
}
