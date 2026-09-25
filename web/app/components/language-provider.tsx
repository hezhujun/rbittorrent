'use client';

import { createContext, useContext, useEffect, useMemo, useSyncExternalStore, type ReactNode } from 'react';
import { DEFAULT_LOCALE, LANGUAGE_STORAGE_KEY, readLocale, writeLocale, translate, type Locale, type Message } from '../lib/i18n';

const LANGUAGE_EVENT = 'rbittorrent:language-changed';
function subscribe(listener: () => void) {
  const storage = (event: StorageEvent) => {
    if (event.key === LANGUAGE_STORAGE_KEY || event.key === null) listener();
  };
  window.addEventListener('storage', storage);
  window.addEventListener(LANGUAGE_EVENT, listener);
  return () => {
    window.removeEventListener('storage', storage);
    window.removeEventListener(LANGUAGE_EVENT, listener);
  };
}
function snapshot(): Locale {
  try { return readLocale(window.localStorage); } catch { return DEFAULT_LOCALE; }
}
function selectLocale(locale: Locale) {
  // Do not report success when browser persistence is unavailable.
  writeLocale(window.localStorage, locale);
  window.dispatchEvent(new Event(LANGUAGE_EVENT));
}
const LanguageContext = createContext({
  locale: DEFAULT_LOCALE as Locale,
  setLocale: selectLocale,
  t: (message: Message, values?: Exclude<Message, string>['values']) => translate(DEFAULT_LOCALE, message, values),
});

export function LanguageProvider({ children }: { children: ReactNode }) {
  const locale = useSyncExternalStore(subscribe, snapshot, () => DEFAULT_LOCALE);
  const value = useMemo(() => ({ locale, setLocale: selectLocale,
    t: (message: Message, values?: Exclude<Message, string>['values']) => translate(locale, message, values),
  }), [locale]);
  useEffect(() => {
    document.documentElement.lang = locale;
    document.title = translate(locale, 'rbittorrent · Web console');
  }, [locale]);
  return <LanguageContext.Provider value={value}>{children}</LanguageContext.Provider>;
}

export function useI18n() { return useContext(LanguageContext); }
