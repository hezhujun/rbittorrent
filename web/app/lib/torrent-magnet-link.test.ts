import { describe, expect, it } from 'vitest';
import { torrentMagnetLink } from './torrent-magnet-link';
import type { TorrentDetail } from './torrents';

function detail(protocol: TorrentDetail['protocol'], id: string): TorrentDetail {
  return {
    id, name: 'Ubuntu 24.04', status: 'running', totalBytes: 1, downloadedBytes: 0,
    uploadedBytes: 0, leftBytes: 1, downloadBytesPerSecond: 0,
    uploadBytesPerSecond: 0, verifiedPieces: 0, selectedPieces: 1,
    connectedPeers: 0, startedAt: 1, downloadPath: '/downloads/Ubuntu',
    sourceType: 'torrent_file', pieceSize: 1, fileCount: 1, private: false,
    protocol, trackers: [], peers: [], peerDiagnostics: [], files: [],
  };
}

describe('torrentMagnetLink', () => {
  it('builds v1 and pure-v2 exact topics', () => {
    const v1 = '11'.repeat(20);
    const v2 = '22'.repeat(32);
    expect(torrentMagnetLink(detail('v1', v1)))
      .toBe(`magnet:?xt=urn:btih:${v1}&dn=Ubuntu%2024.04`);
    expect(torrentMagnetLink(detail('v2', v2)))
      .toBe(`magnet:?xt=urn:btmh:1220${v2}&dn=Ubuntu%2024.04`);
  });

  it('keeps both identities for a hybrid torrent', () => {
    const v1 = '11'.repeat(20);
    const v2 = '22'.repeat(32);
    expect(torrentMagnetLink(detail('hybrid', `${v1}-${v2}`)))
      .toBe(`magnet:?xt=urn:btih:${v1}&xt=urn:btmh:1220${v2}&dn=Ubuntu%2024.04`);
  });

  it('adds unique working trackers and connected peers', () => {
    const torrent = detail('v1', '11'.repeat(20));
    torrent.trackers = [
      { url: 'udp://tracker.example:6969', status: 'working' },
      { url: 'udp://tracker.example:6969', status: 'working' },
      { url: 'https://tracker.example/announce', status: 'working' },
      { url: 'udp://idle.example:80', status: 'not_contacted' },
    ];
    torrent.peers = [
      { address: '192.0.2.1:6881', peerId: '11'.repeat(20) },
      { address: '[2001:db8::1]:51413', peerId: '22'.repeat(20) },
      { address: '192.0.2.1:6881', peerId: '11'.repeat(20) },
    ];

    const link = torrentMagnetLink(torrent);

    expect(link).toContain('&tr=udp%3A%2F%2Ftracker.example%3A6969');
    expect(link).toContain('&tr=https%3A%2F%2Ftracker.example%2Fannounce');
    expect(link).not.toContain('idle.example');
    expect(link?.match(/x\.pe=192/g)).toHaveLength(1);
    expect(link).toContain('&x.pe=%5B2001%3Adb8%3A%3A1%5D%3A51413');
  });

  it('omits redacted or credential-bearing HTTP tracker values', () => {
    const torrent = detail('v1', '11'.repeat(20));
    torrent.trackers = [
      { url: 'https://tracker.example', status: 'working' },
      { url: 'https://user:secret@tracker.example/announce', status: 'working' },
    ];

    expect(torrentMagnetLink(torrent)).not.toContain('&tr=');
  });

  it('rejects unknown protocols and malformed identities', () => {
    expect(torrentMagnetLink(detail('unknown', '11'.repeat(20)))).toBeUndefined();
    expect(torrentMagnetLink(detail('v1', 'not-a-hash'))).toBeUndefined();
  });
});
