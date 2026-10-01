'use client';
import type { Message } from '../lib/i18n';
import { useStartup } from './startup-provider';
import { useI18n } from './language-provider';
import { useState } from 'react';
import { addDhtNode } from '../lib/discovery';

export function DhtSettings() {
  const { t } = useI18n();
  const { mutationsBlocked } = useStartup();
  const [address, setAddress] = useState('');
  const [pending, setPending] = useState(false);
  const [message, setMessage] = useState<Message>('');
  const [error, setError] = useState('');
  return <section className="discovery-panel" aria-labelledby="dht-settings-title">
    <h2 id="dht-settings-title">{t("DHT settings")}</h2>
    <p>{t("Shared by downloads and discovery. Adding a node does not start the collector.")}</p>
    <form className="discovery-search" onSubmit={event => {
      event.preventDefault();
      if (mutationsBlocked || pending || !address.trim()) return;
      setPending(true); setMessage(''); setError('');
      void addDhtNode(address).then(node => {
        setMessage({ key: 'Verified node {address} · {id}. Added to the shared DHT routing table.', values: { address: node.address, id: node.nodeId } });
        setAddress('');
      }).catch(error => setError(error instanceof Error ? error.message : 'Could not add DHT node'))
        .finally(() => setPending(false));
    }}>
      <label htmlFor="dht-node">{t("Add DHT node")}</label>
      <input id="dht-node" aria-describedby="dht-node-help" placeholder={t("host:6881 or [IPv6]:6881")} maxLength={320}
        value={address} disabled={pending} onChange={event => setAddress(event.target.value)} />
      <button type="submit" disabled={mutationsBlocked || pending || !address.trim()}>{pending ? t("Verifying node…") : t("Add node")}</button>
    </form>
    <p id="dht-node-help">{t("Enter the node’s UDP port. DHT starts on demand and stays available until service shutdown. This does not save a startup bootstrap address.")}</p>
    {message && <p role="status">{t(message)}</p>}
    {error && <p role="alert">{t(error)}</p>}
  </section>;
}
