import { describe, expect, it, vi } from 'vitest';
import { addTorrent, hasTorrentSource } from './add-torrent';

describe('addTorrent', () => {
  it('only enables source submission for non-blank input', () => {
    expect(hasTorrentSource('   ')).toBe(false);
    expect(hasTorrentSource(' magnet:?xt=urn:btih:abc ')).toBe(true);
  });

  it('posts a trimmed source and returns the new task id', async () => {
    const fetcher = vi.fn().mockResolvedValue(
      new Response(JSON.stringify({ id: 'task-123' }), {
        status: 201,
        headers: { 'content-type': 'application/json' },
      }),
    );

    await expect(addTorrent('  magnet:?xt=urn:btih:abc  ', fetcher)).resolves.toBe('task-123');
    expect(fetcher).toHaveBeenCalledWith('/api/v1/torrents', {
      method: 'POST',
      headers: { accept: 'application/json', 'content-type': 'application/json' },
      body: JSON.stringify({ source: 'magnet:?xt=urn:btih:abc' }),
    });
  });

  it('rejects blank input without making a request', async () => {
    const fetcher = vi.fn();

    await expect(addTorrent('   ', fetcher)).rejects.toThrow('Enter a torrent source');
    expect(fetcher).not.toHaveBeenCalled();
  });

  it('uses the structured service error message', async () => {
    const fetcher = vi.fn().mockResolvedValue(
      new Response(
        JSON.stringify({
          error: { code: 'torrent_start_failed', message: 'torrent file was not found' },
        }),
        { status: 422, headers: { 'content-type': 'application/json' } },
      ),
    );

    await expect(addTorrent('/missing/example.torrent', fetcher)).rejects.toThrow(
      'torrent file was not found',
    );
  });

  it('rejects a malformed success response', async () => {
    const fetcher = vi.fn().mockResolvedValue(
      new Response(JSON.stringify({ task: 'task-123' }), { status: 201 }),
    );

    await expect(addTorrent('example.torrent', fetcher)).rejects.toThrow(
      'Invalid add torrent response',
    );
  });
});
