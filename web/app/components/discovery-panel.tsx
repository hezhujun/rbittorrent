'use client';
import { useEffect, useRef, useState } from 'react';
import { fetchDiscovery, fetchDiscoveryDetail, updateDiscovery, downloadDiscovery, addDhtNode, type DiscoverySnapshot, type DiscoveryDetail } from '../lib/discovery';
import { formatBytes } from '../lib/torrents';

export function DiscoveryPanel({ onAdded }: { onAdded: () => void }) {
  const [snapshot, setSnapshot] = useState<DiscoverySnapshot>();
  const [offline, setOffline] = useState(false);
  const [error, setError] = useState('');
  const [message, setMessage] = useState('');
  const [nodeAddress, setNodeAddress] = useState('');
  const [nodePending, setNodePending] = useState(false);
  const [search, setSearch] = useState('');
  const [query, setQuery] = useState('');
  const [offset, setOffset] = useState(0);
  const [reload, setReload] = useState(0);
  const [pending, setPending] = useState(false);
  const [detail, setDetail] = useState<DiscoveryDetail>();
  const [detailPending, setDetailPending] = useState(false);
  const generation = useRef(0);
  useEffect(() => {
    let cancelled = false;
    let timer: ReturnType<typeof setTimeout>;
    async function load() {
      try {
        const value = await fetchDiscovery(query, offset);
        if (!cancelled) { setSnapshot(value); setOffline(false); }
      } catch {
        if (!cancelled) setOffline(true);
      } finally {
        if (!cancelled) timer = setTimeout(load, 5000);
      }
    }
    void load();
    return () => { cancelled = true; clearTimeout(timer); };
  }, [query, offset, reload]);
  useEffect(() => () => { generation.current++; }, []);
  async function mutate(action: () => Promise<void>) {
    setPending(true); setError(''); setMessage('');
    try { await action(); setReload(value => value + 1); }
    catch (error) { setError(error instanceof Error ? error.message : 'Discovery request failed'); }
    finally { setPending(false); }
  }
  async function showDetail(id: string, fileOffset = 0) {
    const current = ++generation.current;
    setDetailPending(true); setError('');
    try { const value = await fetchDiscoveryDetail(id, fileOffset); if (current === generation.current) setDetail(value); }
    catch (error) { if (current === generation.current) setError(error instanceof Error ? error.message : 'Could not load details'); }
    finally { if (current === generation.current) setDetailPending(false); }
  }
  const disabled = pending || offline || !snapshot;
  return <section id="discovery" className="discovery-panel" aria-labelledby="discovery-title">
    <div className="discovery-heading"><div><p className="eyebrow">DHT catalogue</p><h2 id="discovery-title">Discover torrents</h2></div>
      <button disabled={disabled} onClick={() => void mutate(async () => { await updateDiscovery(!snapshot!.status.enabled); })}>
        {pending ? 'Saving…' : snapshot?.status.enabled ? 'Pause collection' : 'Resume collection'}
      </button>
    </div>
    <p>Observations from this node. Names and files appear after verified v1 metadata is collected. Content downloads start only when you choose Add download.</p>
    {offline && <p role="status">Discovery is offline. Showing the last successful snapshot; reconnecting…</p>}
    {snapshot && <p className="discovery-stats">{snapshot.status.enabled ? 'Collecting' : 'Paused'} · {snapshot.page.total} matching records · {snapshot.status.active} metadata jobs · {snapshot.status.dropped} dropped observations · UDP {snapshot.status.udpAddress}</p>}
    {snapshot && <div className="discovery-diagnostics">
      <p>Good routing nodes: {snapshot.status.goodNodes} · Latest response from retained nodes: {snapshot.status.lastRoutingResponseAt === null ? 'None recorded' : new Date(snapshot.status.lastRoutingResponseAt * 1000).toLocaleString()}</p>
      <p>Bootstrap attempt: {{ not_started: 'Not started', running: 'In progress', succeeded: 'Completed', failed: 'Incomplete — no successful iterative response', timed_out: 'Incomplete — overall time budget exhausted' }[snapshot.status.bootstrap.outcome]}{['failed', 'timed_out'].includes(snapshot.status.bootstrap.outcome) && '. Retrying in five minutes.'}</p>
      <p>Routing evidence and bootstrap results are independent; neither guarantees current Internet reachability.</p>
      {snapshot.status.bootstrap.steps.length > 0 && <details><summary>Bootstrap diagnostics</summary>
        <ul>{snapshot.status.bootstrap.steps.map((step, index) => <li key={index}>
          {{ dns: 'DNS / address resolution', entry_query: 'Entry query', lookup: 'Iterative lookup' }[step.stage]}{step.endpoint && ` · ${step.endpoint}`} · {step.outcome.replaceAll('_', ' ')} · {step.elapsedMs} ms{step.error && ` · ${step.error}`}
        </li>)}</ul>
      </details>}
    </div>}
    {snapshot?.status.error && <p role="status">{snapshot.status.error}</p>}
    <form className="discovery-search" onSubmit={event => {
      event.preventDefault();
      if (disabled || !nodeAddress.trim()) return;
      void mutate(async () => {
        setNodePending(true);
        try {
          const node = await addDhtNode(nodeAddress);
          setMessage(`Verified node ${node.address} · ${node.nodeId}. Added to the running DHT routing table.`);
          setNodeAddress('');
        } finally { setNodePending(false); }
      });
    }}>
      <label htmlFor="discovery-node">Add DHT node</label>
      <input id="discovery-node" aria-describedby="discovery-node-help" placeholder="host:6881 or [IPv6]:6881" maxLength={320} value={nodeAddress} disabled={pending} onChange={event => setNodeAddress(event.target.value)} />
      <button type="submit" disabled={disabled || !nodeAddress.trim()}>{nodePending ? 'Verifying node…' : 'Add node'}</button>
    </form>
    <p id="discovery-node-help">Enter the node’s UDP port. Verified nodes join the current routing table without restarting; this does not save a startup bootstrap address.</p>
    <form className="discovery-search" onSubmit={event => { event.preventDefault(); setQuery(search.trim()); setOffset(0); }}>
      <label htmlFor="discovery-search">Search name or hash</label><input id="discovery-search" maxLength={256} value={search} onChange={event => setSearch(event.target.value)} />
      <button type="submit">Search</button>
    </form>
    {error && <p role="alert">{error}</p>}{message && <p role="status">{message}</p>}
    {!snapshot && !offline && <p role="status">Loading discovery…</p>}
    {snapshot?.page.items.length === 0 && <p>No matching observations yet. Incoming DHT traffic depends on UDP reachability and routing; a single node sees only part of the network.</p>}
    <ul className="discovery-list">{snapshot?.page.items.map(item => <li key={item.id}>
      <div><strong>{item.name ?? 'Metadata not resolved'}</strong><code>{item.id}</code>
        <small>{item.status === 'ready' ? `${formatBytes(item.totalBytes!)} · ${item.fileCount} files` : item.status.replaceAll('_', ' ')} · {item.observations} observations · {item.source}</small>
        <small>Last seen {new Date(item.lastSeen * 1000).toLocaleString()}{item.nextRetryAt > 0 ? ` · Retry ${new Date(item.nextRetryAt * 1000).toLocaleString()}` : ''}</small>
      </div>
      <div className="discovery-actions"><button disabled={detailPending} onClick={() => void showDetail(item.id)}>Details</button>
        <button disabled={disabled || item.status !== 'ready'} onClick={() => void mutate(async () => { await downloadDiscovery(item.id); onAdded(); setMessage(`Added ${item.name ?? item.id} to downloads`); })}>Add download</button></div>
    </li>)}</ul>
    {snapshot && <div className="discovery-actions"><button disabled={offset === 0} onClick={() => setOffset(value => Math.max(0, value - 50))}>Previous</button><span>{snapshot.page.total === 0 ? 0 : snapshot.page.offset + 1}–{snapshot.page.offset + snapshot.page.items.length} of {snapshot.page.total}</span><button disabled={offset + 50 >= snapshot.page.total} onClick={() => setOffset(value => value + 50)}>Next</button></div>}
    {detailPending && <p role="status">Loading files…</p>}
    {detail && <div className="discovery-detail"><div className="discovery-heading"><h3>{detail.torrent.name ?? detail.torrent.id}</h3><button onClick={() => { generation.current++; setDetail(undefined); setDetailPending(false); }}>Close details</button></div>
      <p>First seen {new Date(detail.torrent.firstSeen * 1000).toLocaleString()} · {detail.torrent.attempts} collection attempts</p>
      {detail.torrent.error && <p>{detail.torrent.error}</p>}
      <ul>{detail.files.map((file, index) => <li key={index}><span>{file.path}</span><span>{formatBytes(file.length)}</span></li>)}</ul>
      {detail.torrent.fileCount > 100 && <div className="discovery-actions"><button disabled={detailPending || detail.fileOffset === 0} onClick={() => void showDetail(detail.torrent.id, Math.max(0, detail.fileOffset - 100))}>Previous files</button><button disabled={detailPending || detail.fileOffset + 100 >= detail.torrent.fileCount} onClick={() => void showDetail(detail.torrent.id, detail.fileOffset + 100)}>Next files</button></div>}
    </div>}
  </section>;
}
