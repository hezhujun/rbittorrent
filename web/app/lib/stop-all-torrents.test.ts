import { describe, expect, it, vi } from 'vitest';
import { stopAllTorrents } from './stop-all-torrents';

describe('stopAllTorrents', () => {
  it('posts JSON to the collection stop endpoint', async () => {
    const fetcher = vi.fn().mockResolvedValue(new Response(null, { status: 204 }));

    await expect(stopAllTorrents(fetcher)).resolves.toBeUndefined();
    expect(fetcher).toHaveBeenCalledWith('/api/v1/torrents/stop', {
      method: 'POST',
      headers: { accept: 'application/json', 'content-type': 'application/json' },
    });
  });

  it('uses the structured batch error from the service', async () => {
    const fetcher = vi.fn().mockResolvedValue(
      new Response(
        JSON.stringify({
          error: { code: 'stop_all_failed', message: 'first: checkpoint failed' },
        }),
        { status: 500, headers: { 'content-type': 'application/json' } },
      ),
    );

    await expect(stopAllTorrents(fetcher)).rejects.toThrow('first: checkpoint failed');
  });

  it('falls back when the error response is not JSON', async () => {
    const fetcher = vi.fn().mockResolvedValue(new Response('broken', { status: 500 }));

    await expect(stopAllTorrents(fetcher)).rejects.toThrow('Could not stop torrents (500)');
  });
});
