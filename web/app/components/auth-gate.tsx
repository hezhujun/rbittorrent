'use client';

import { FormEvent, ReactNode, useEffect, useState } from 'react';
import { clearAuthToken, fetchAuthStatus, getAuthToken, login } from '../lib/auth';

type AuthGateProps = {
  children: ReactNode;
};

export function AuthGate({ children }: AuthGateProps) {
  const [state, setState] = useState<'checking' | 'open' | 'locked'>('checking');
  const [password, setPassword] = useState('');
  const [message, setMessage] = useState<string>();
  const [submitting, setSubmitting] = useState(false);

  useEffect(() => {
    let cancelled = false;
    fetchAuthStatus()
      .then((status) => {
        if (cancelled) return;
        if (!status.enabled || getAuthToken()) {
          setState('open');
        } else {
          setState('locked');
        }
      })
      .catch(() => {
        if (!cancelled) setState('open');
      });
    const requireAuth = () => {
      clearAuthToken();
      setState('locked');
      setMessage('Session expired. Log in again.');
    };
    window.addEventListener('rbittorrent:auth-required', requireAuth);
    return () => {
      cancelled = true;
      window.removeEventListener('rbittorrent:auth-required', requireAuth);
    };
  }, []);

  async function submit(event: FormEvent<HTMLFormElement>) {
    event.preventDefault();
    const trimmed = password.trim();
    if (!trimmed) return;
    setSubmitting(true);
    setMessage(undefined);
    try {
      await login(trimmed);
      setPassword('');
      setState('open');
    } catch (error) {
      setMessage(error instanceof Error ? error.message : 'Login failed');
    } finally {
      setSubmitting(false);
    }
  }

  if (state === 'checking') {
    return <p className="auth-card" role="status">Checking access...</p>;
  }
  if (state === 'open') return children;
  return (
    <section className="auth-card" aria-labelledby="login-title">
      <div>
        <p className="eyebrow">Private console</p>
        <h1 id="login-title">Sign in to rbittorrent</h1>
        <p>Enter the service password to manage downloads from this browser.</p>
      </div>
      <form onSubmit={submit}>
        <label>
          <span>Password</span>
          <input
            type="password"
            value={password}
            autoComplete="current-password"
            onChange={(event) => setPassword(event.target.value)}
            disabled={submitting}
          />
        </label>
        <button type="submit" disabled={submitting || password.trim() === ''}>
          {submitting ? 'Signing in...' : 'Sign in'}
        </button>
      </form>
      {message && <p className="auth-card__error" role="alert">{message}</p>}
    </section>
  );
}
