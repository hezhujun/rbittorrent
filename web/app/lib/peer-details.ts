import type { TorrentPeer } from './contracts/peers';
export { isTorrentPeer } from './contracts/peers';
export type { TorrentPeer } from './contracts/peers';

export function peerProgress(p: TorrentPeer): number | undefined {
  return p.availablePieces != null && p.totalPieces != null && p.totalPieces > 0 ? p.availablePieces / p.totalPieces * 100 : undefined;
}
export function peerFlags(p: TorrentPeer): string {
  let flags = '';
  if (p.amInterested === true && p.peerChoking !== undefined) flags += p.peerChoking ? 'd' : 'D';
  if (p.peerInterested === true && p.amChoking !== undefined) flags += p.amChoking ? 'u' : 'U';
  if (p.direction === 'inbound') flags += 'I';
  if (p.transport === 'mse-tcp') flags += 'E';
  return flags || '—';
}
export type PeerSort = 'address' | 'client' | 'transport' | 'progress' | 'downloadBytesPerSecond' | 'uploadBytesPerSecond' | 'downloadedBytes' | 'uploadedBytes' | 'connectedSeconds';
export function sortPeers(peers: TorrentPeer[], key: PeerSort, descending: boolean): TorrentPeer[] {
  return [...peers].sort((a, b) => {
    const x = key === 'progress' ? peerProgress(a) : a[key];
    const y = key === 'progress' ? peerProgress(b) : b[key];
    if (x == null) return y == null ? 0 : 1;
    if (y == null) return -1;
    const order = typeof x === 'number' && typeof y === 'number' ? x - y : String(x).localeCompare(String(y));
    return order * (descending ? -1 : 1) || a.address.localeCompare(b.address);
  });
}
