import { describe, expect, it, vi } from 'vitest';
import { restartAllTorrents } from './restart-all-torrents';

describe('restartAllTorrents', () => {
  it('posts JSON to the collection restart endpoint', async () => {
    const fetcher = vi.fn().mockResolvedValue(new Response(null, { status: 204 }));

    await expect(restartAllTorrents(fetcher)).resolves.toBeUndefined();
    expect(fetcher).toHaveBeenCalledWith('/api/v1/torrents/restart', {
      method: 'POST',
      headers: { accept: 'application/json', 'content-type': 'application/json' },
    });
  });

  it('uses the structured batch error from the service', async () => {
    const fetcher = vi.fn().mockResolvedValue(
      new Response(
        JSON.stringify({
          error: { code: 'restart_all_failed', message: 'first: source missing' },
        }),
        { status: 500, headers: { 'content-type': 'application/json' } },
      ),
    );

    await expect(restartAllTorrents(fetcher)).rejects.toThrow('first: source missing');
  });

  it('falls back when the error response is not JSON', async () => {
    const fetcher = vi.fn().mockResolvedValue(new Response('broken', { status: 500 }));

    await expect(restartAllTorrents(fetcher)).rejects.toThrow(
      'Could not restart torrents (500)',
    );
  });
});
