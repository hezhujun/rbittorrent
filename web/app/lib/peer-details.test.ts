import { describe, expect, it } from 'vitest';
import { isTorrentPeer, peerFlags, peerProgress, sortPeers, type TorrentPeer } from './peer-details';
const base: TorrentPeer = { address: '[::1]:6881', peerId: '00' };
describe('peer details', () => {
  it('accepts older APIs without inventing telemetry', () => {
    expect(isTorrentPeer(base)).toBe(true);
    expect(peerProgress(base)).toBeUndefined();
    expect(peerFlags(base)).toBe('—');
  });
  it('rejects malformed telemetry and inconsistent inventory', () => {
    for (const extra of [{ downloadedBytes: -1 }, { uploadedBytes: NaN }, { amChoking: 'false' }, { transport: 'guess' }, { availablePieces: 2, totalPieces: 1 }, { availablePieces: 1 }, { totalPieces: null, availablePieces: 1 }]) expect(isTorrentPeer({ ...base, ...extra })).toBe(false);
    expect(isTorrentPeer({ ...base, availablePieces: null, totalPieces: null })).toBe(true);
  });
  it('computes reported progress and explicit choke flags', () => {
    expect(peerProgress({ ...base, availablePieces: 1, totalPieces: 4 })).toBe(25);
    expect(peerProgress({ ...base, availablePieces: 0, totalPieces: 0 })).toBeUndefined();
    expect(peerFlags({ ...base, amInterested: true, peerChoking: true, peerInterested: true, amChoking: false, direction: 'inbound', transport: 'mse-tcp' })).toBe('dUIE');
  });
  it('sorts numerically without mutating input and keeps unknown last', () => {
    const peers = [base, { ...base, address: 'a', downloadedBytes: 10 }, { ...base, address: 'b', downloadedBytes: 2 }];
    expect(sortPeers(peers, 'downloadedBytes', false).map(p => p.downloadedBytes)).toEqual([2, 10, undefined]);
    expect(sortPeers(peers, 'downloadedBytes', true).map(p => p.downloadedBytes)).toEqual([10, 2, undefined]);
    expect(peers[0]).toBe(base);
  });
});
