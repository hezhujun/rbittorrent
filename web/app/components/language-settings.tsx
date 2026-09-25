'use client';
import { useState } from 'react';
import { useI18n } from './language-provider';
import { normalizeLocale } from '../lib/i18n';

export function LanguageSelector({ compact = false }: { compact?: boolean }) {
  const { locale, setLocale, t } = useI18n();
  const [failed, setFailed] = useState(false);
  return <div className={compact ? 'language-selector language-selector--compact' : 'language-selector'}>
    <label><span>{t('Language')}</span>
      <select value={locale} onChange={event => {
        try { setLocale(normalizeLocale(event.target.value)); setFailed(false); }
        catch { setFailed(true); }
      }}>
        <option value="en" lang="en">English</option>
        <option value="zh-CN" lang="zh-CN">简体中文</option>
      </select>
    </label>
    {failed && <small role="alert">{t('Could not save language. Allow browser storage and try again.')}</small>}
  </div>;
}

export function LanguageSettings() {
  const { t } = useI18n();
  return <section className="password-settings language-settings" aria-labelledby="language-settings-title">
    <h2 id="language-settings-title">{t('Display language')}</h2>
    <p>{t('Applies to this browser across all backend services. Saved automatically.')}</p>
    <LanguageSelector />
  </section>;
}
