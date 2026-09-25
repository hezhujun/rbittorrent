'use client';
import { useI18n } from './language-provider';

import { FormEvent, useState } from 'react';
import { changePassword } from '../lib/auth';

export function PasswordSettings() {
  const { t } = useI18n();
  const [currentPassword, setCurrentPassword] = useState('');
  const [newPassword, setNewPassword] = useState('');
  const [confirmation, setConfirmation] = useState('');
  const [saving, setSaving] = useState(false);
  const [message, setMessage] = useState<{ kind: 'success' | 'error'; text: string }>();

  async function submit(event: FormEvent<HTMLFormElement>) {
    event.preventDefault();
    if (newPassword !== confirmation) {
      setMessage({ kind: 'error', text: 'New passwords do not match' });
      return;
    }
    setSaving(true);
    setMessage(undefined);
    try {
      await changePassword(currentPassword, newPassword);
      setCurrentPassword('');
      setNewPassword('');
      setConfirmation('');
      setMessage({ kind: 'success', text: 'Password updated. This session remains signed in for 24 hours.' });
    } catch (error) {
      setMessage({ kind: 'error', text: error instanceof Error ? error.message : 'Password update failed' });
    } finally {
      setSaving(false);
    }
  }

  return (
    <section className="password-settings" aria-labelledby="password-settings-title">
      <div><p className="eyebrow">{t("Access")}</p><h2 id="password-settings-title">{t("Change password")}</h2></div>
      <form onSubmit={submit}>
        <label><span>{t("Current password")}</span><input type="password" autoComplete="current-password" value={currentPassword} onChange={(event) => setCurrentPassword(event.target.value)} disabled={saving} /></label>
        <label><span>{t("New password")}</span><input type="password" autoComplete="new-password" value={newPassword} onChange={(event) => setNewPassword(event.target.value)} disabled={saving} /></label>
        <label><span>{t("Confirm new password")}</span><input type="password" autoComplete="new-password" value={confirmation} onChange={(event) => setConfirmation(event.target.value)} disabled={saving} /></label>
        <button type="submit" disabled={saving || currentPassword === '' || newPassword === '' || confirmation === ''}>{saving ? t("Updating...") : t("Update password")}</button>
        {message && <small className={message.kind === 'error' ? 'form-error' : undefined} role={message.kind === 'error' ? 'alert' : 'status'}>{t(message.text)}</small>}
      </form>
    </section>
  );
}
