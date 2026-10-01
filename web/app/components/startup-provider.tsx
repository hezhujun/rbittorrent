'use client';
import { createContext, useContext, useEffect, useState, type ReactNode } from 'react';
import { initialStartupState, startupBlocksMutations, watchStartup, type StartupState } from '../lib/startup';
import { useI18n } from './language-provider';

const StartupContext = createContext<StartupState>(initialStartupState);
export function useStartup() {
  const state = useContext(StartupContext);
  return { ...state, mutationsBlocked: startupBlocksMutations(state) };
}

export function StartupProvider({ children }: { children: ReactNode }) {
  const [state, setState] = useState(initialStartupState);
  useEffect(() => watchStartup(setState), []);
  return <StartupContext.Provider value={state}>
    <StartupNotice state={state} />
    {children}
  </StartupContext.Provider>;
}

export function StartupNotice({ state }: { state: StartupState }) {
  const { t } = useI18n();
  const snapshot = state.snapshot;
  if (!state.unavailable && (snapshot === null || snapshot?.phase === 'ready' && snapshot.failed === 0)) return null;
  return <section className="auth-card startup-notice" role="status" aria-live="polite">
    <strong>{t(state.unavailable ? 'Recovery status unavailable' : snapshot === undefined ? 'Checking startup recovery…'
      : snapshot?.phase === 'stopping' ? 'Service stopping' : snapshot?.phase === 'ready' ? 'Recovery finished with errors' : 'Service online · recovering tasks')}</strong>
    {snapshot && <p>{t('Recovery plan: {completed} / {total} processed · {failed} failed', { completed: snapshot.completed, total: snapshot.total, failed: snapshot.failed })}</p>}
    {state.unavailable && <p>{t('Retrying recovery status. Task data remains readable; conflicting changes are paused.')}</p>}
    {startupBlocksMutations(state) && <p>{t('You can read task details and stop tasks. Adding, restarting, removing and changing settings are paused until recovery is ready.')}</p>}
  </section>;
}
