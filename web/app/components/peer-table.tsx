'use client';
import { useState } from 'react';
import { useI18n } from './language-provider';
import { formatBytes, formatByteRate } from '../lib/torrents';
import { peerFlags, peerProgress, sortPeers, type PeerSort, type TorrentPeer } from '../lib/peer-details';

const columns: [PeerSort, string][] = [['address', 'IP : Port'], ['client', 'Client'], ['transport', 'Connection'], ['progress', 'Peer progress'], ['downloadBytesPerSecond', 'Down speed'], ['uploadBytesPerSecond', 'Up speed'], ['downloadedBytes', 'Downloaded'], ['uploadedBytes', 'Uploaded'], ['connectedSeconds', 'Connected for']];
export function PeerTable({ peers }: { peers: TorrentPeer[] }) {
  const { t, locale } = useI18n();
  const [sort, setSort] = useState<PeerSort>('downloadBytesPerSecond');
  const [descending, setDescending] = useState(true);
  const [filter, setFilter] = useState('');
  const visible = sortPeers(peers.filter(p => `${p.address} ${p.client ?? ''} ${p.peerId}`.toLowerCase().includes(filter.toLowerCase())), sort, descending);
  const number = (v: number | undefined, format: (n: number) => string) => v === undefined ? '—' : format(v);
  const yes = (v: boolean | undefined) => v === undefined ? '—' : t(v ? 'Yes' : 'No');
  return <section className="peer-details" aria-label={t('Connected peers')}>
    <div className="peer-details__toolbar"><strong>{t('Connected peers')} ({peers.length})</strong><label>{t('Filter peers')}<input value={filter} onChange={e => setFilter(e.target.value)} placeholder={t('Address, client or Peer ID')} /></label></div>
    <p className="torrent-detail-empty">{t('Progress is reported by the peer. Traffic totals belong to this connection; speeds use five complete seconds. A dash means unavailable.')}</p>
    {visible.length === 0 ? <p>{t(peers.length ? 'No matching peers' : 'No connected peers')}</p> : <div className="torrent-detail-table-wrap"><table className="torrent-detail-table peer-details__table"><thead><tr>{columns.map(([key, label]) => <th key={key} aria-sort={sort === key ? descending ? 'descending' : 'ascending' : 'none'}><button type="button" onClick={() => { setSort(key); setDescending(sort === key ? !descending : !['address', 'client', 'transport'].includes(key)); }}>{t(label)}{sort === key ? descending ? ' ↓' : ' ↑' : ''}</button></th>)}<th>{t('Flags')}</th><th>{t('Details')}</th></tr></thead><tbody>{visible.map(p => {
      const progress = peerProgress(p);
      return <tr key={`${p.sessionId ?? ''}:${p.address}:${p.peerId}`}>
        <td>{p.address}</td><td>{p.client || t('Unknown')}</td><td>{p.transport ?? '—'}<small>{p.direction ? t(p.direction === 'inbound' ? 'Incoming' : 'Outgoing') : '—'}</small></td>
        <td>{progress === undefined ? '—' : <><progress max={100} value={progress} aria-label={t('Peer progress')} /> {progress.toLocaleString(locale, { maximumFractionDigits: 1 })}%</>}</td>
        <td>{number(p.downloadBytesPerSecond, formatByteRate)}</td><td>{number(p.uploadBytesPerSecond, formatByteRate)}</td><td>{number(p.downloadedBytes, formatBytes)}</td><td>{number(p.uploadedBytes, formatBytes)}</td><td>{number(p.connectedSeconds, n => `${Math.floor(n / 3600)}:${String(Math.floor(n / 60) % 60).padStart(2, '0')}:${String(n % 60).padStart(2, '0')}`)}</td>
        <td>{peerFlags(p)}</td><td><details><summary>{t('Details')}</summary><dl><dt>Peer ID</dt><dd>{p.peerId}</dd><dt>{t('Session ID')}</dt><dd>{p.sessionId ?? '—'}</dd><dt>{t('Available pieces')}</dt><dd>{p.availablePieces ?? '—'} / {p.totalPieces ?? '—'}</dd><dt>{t('Pending requests')}</dt><dd>{p.pendingRequests ?? '—'}</dd><dt>{t('We are interested')}</dt><dd>{yes(p.amInterested)}</dd><dt>{t('Peer chokes us')}</dt><dd>{yes(p.peerChoking)}</dd><dt>{t('Peer is interested')}</dt><dd>{yes(p.peerInterested)}</dd><dt>{t('We choke peer')}</dt><dd>{yes(p.amChoking)}</dd></dl></details></td>
      </tr>;
    })}</tbody></table></div>}
    <p className="torrent-detail-empty">{t('D/d: we want data, unchoked/choked. U/u: peer wants data, unchoked/choked. I: incoming. E: MSE encrypted TCP.')}</p>
  </section>;
}
