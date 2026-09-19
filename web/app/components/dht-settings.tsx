'use client';
import { useState } from 'react';
import { addDhtNode } from '../lib/discovery';

export function DhtSettings() {
  const [address, setAddress] = useState('');
  const [pending, setPending] = useState(false);
  const [message, setMessage] = useState('');
  const [error, setError] = useState('');
  return <section className="discovery-panel" aria-labelledby="dht-settings-title">
    <h2 id="dht-settings-title">DHT settings</h2>
    <p>Shared by downloads and discovery. Adding a node does not start the collector.</p>
    <form className="discovery-search" onSubmit={event => {
      event.preventDefault();
      if (pending || !address.trim()) return;
      setPending(true); setMessage(''); setError('');
      void addDhtNode(address).then(node => {
        setMessage(`Verified node ${node.address} · ${node.nodeId}. Added to the shared DHT routing table.`);
        setAddress('');
      }).catch(error => setError(error instanceof Error ? error.message : 'Could not add DHT node'))
        .finally(() => setPending(false));
    }}>
      <label htmlFor="dht-node">Add DHT node</label>
      <input id="dht-node" aria-describedby="dht-node-help" placeholder="host:6881 or [IPv6]:6881" maxLength={320}
        value={address} disabled={pending} onChange={event => setAddress(event.target.value)} />
      <button type="submit" disabled={pending || !address.trim()}>{pending ? 'Verifying node…' : 'Add node'}</button>
    </form>
    <p id="dht-node-help">Enter the node’s UDP port. DHT starts on demand and stays available until service shutdown. This does not save a startup bootstrap address.</p>
    {message && <p role="status">{message}</p>}
    {error && <p role="alert">{error}</p>}
  </section>;
}
