import { describe, expect, it, vi } from 'vitest';
import { addTorrentPeer, canAddTorrentPeer } from './add-peer';

describe('addTorrentPeer', () => {
  it('posts a normalized peer endpoint to the encoded task peers endpoint', async () => {
    const fetcher = vi.fn().mockResolvedValue(new Response(null, { status: 202 }));

    await expect(addTorrentPeer('task/one', '  127.0.0.1:6881  ', fetcher)).resolves.toBeUndefined();
    expect(fetcher).toHaveBeenCalledWith('/api/v1/torrents/task%2Fone/peers', {
      method: 'POST',
      headers: { accept: 'application/json', 'content-type': 'application/json' },
      body: JSON.stringify({ peer: '127.0.0.1:6881' }),
    });
  });

  it('uses a structured service error message', async () => {
    const fetcher = vi.fn().mockResolvedValue(
      new Response(
        JSON.stringify({
          error: { code: 'invalid_peer_endpoint', message: 'invalid peer endpoint: peer must contain a non-zero port' },
        }),
        { status: 400, headers: { 'content-type': 'application/json' } },
      ),
    );

    await expect(addTorrentPeer('task', '127.0.0.1:0', fetcher)).rejects.toThrow(
      'invalid peer endpoint: peer must contain a non-zero port',
    );
  });

  it('falls back when an error response is not valid JSON', async () => {
    const fetcher = vi.fn().mockResolvedValue(new Response('broken', { status: 500 }));

    await expect(addTorrentPeer('task', '127.0.0.1:6881', fetcher)).rejects.toThrow(
      'Could not add peer (500)',
    );
  });

  it('rejects blank input without making a request', async () => {
    const fetcher = vi.fn();

    await expect(addTorrentPeer('task', ' ', fetcher)).rejects.toThrow('Peer endpoint is required');
    await expect(addTorrentPeer('', '127.0.0.1:6881', fetcher)).rejects.toThrow('Torrent task id is required');
    expect(fetcher).not.toHaveBeenCalled();
  });
});


describe('manual peer availability', () => {
  it.each(['resolving_metadata', 'waiting_for_retry', 'failed', 'stopped'] as const)('allows %s magnet metadata tasks', (status) => {
    expect(canAddTorrentPeer({ status, protocol: 'unknown', sourceType: 'magnet' })).toBe(true);
  });

  it('preserves restrictions for resolved and non-magnet tasks', () => {
    expect(canAddTorrentPeer({ status: 'running', protocol: 'v1', sourceType: 'torrent_file' })).toBe(true);
    expect(canAddTorrentPeer({ status: 'running', protocol: 'v2', sourceType: 'magnet' })).toBe(false);
    expect(canAddTorrentPeer({ status: 'failed', protocol: 'v1', sourceType: 'magnet' })).toBe(false);
    expect(canAddTorrentPeer({ status: 'failed', protocol: 'unknown', sourceType: 'http' })).toBe(false);
    expect(canAddTorrentPeer({ status: 'stopping', protocol: 'unknown', sourceType: 'magnet' })).toBe(false);
  });
});
