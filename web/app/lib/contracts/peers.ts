export interface TorrentPeer {
  address: string; peerId: string;
  sessionId?: number; client?: string | null; transport?: string | null;
  direction?: 'inbound' | 'outbound'; connectedSeconds?: number;
  availablePieces?: number | null; totalPieces?: number | null;
  downloadedBytes?: number; uploadedBytes?: number;
  downloadBytesPerSecond?: number; uploadBytesPerSecond?: number;
  amChoking?: boolean; amInterested?: boolean; peerChoking?: boolean; peerInterested?: boolean;
  pendingRequests?: number;
}
export function isTorrentPeer(value: unknown): value is TorrentPeer {
  if (!value || typeof value !== 'object') return false;
  const p = value as Record<string, unknown>;
  if (typeof p.address !== 'string' || typeof p.peerId !== 'string') return false;
  for (const k of ['sessionId', 'connectedSeconds', 'downloadedBytes', 'uploadedBytes', 'downloadBytesPerSecond', 'uploadBytesPerSecond', 'pendingRequests', 'availablePieces', 'totalPieces']) {
    const v = p[k];
    if (v === undefined || ((k === 'availablePieces' || k === 'totalPieces') && v === null)) continue;
    if (typeof v !== 'number' || !Number.isSafeInteger(v) || v < 0) return false;
  }
  for (const k of ['amChoking', 'amInterested', 'peerChoking', 'peerInterested']) if (p[k] !== undefined && typeof p[k] !== 'boolean') return false;
  if (p.client != null && typeof p.client !== 'string') return false;
  if (p.transport != null && !['tcp', 'mse-tcp', 'utp', 'webtorrent'].includes(p.transport as string)) return false;
  if (p.direction !== undefined && !['inbound', 'outbound'].includes(p.direction as string)) return false;
  if ((p.availablePieces == null) !== (p.totalPieces == null)) return false;
  return p.availablePieces == null || (p.availablePieces as number) <= (p.totalPieces as number);
}
