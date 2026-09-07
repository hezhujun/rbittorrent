import { describe, expect, it, vi } from 'vitest';
import { stopTorrent } from './stop-torrent';

describe('stopTorrent', () => {
  it('posts to the encoded task stop endpoint', async () => {
    const fetcher = vi.fn().mockResolvedValue(new Response(null, { status: 204 }));

    await expect(stopTorrent('task/with space', fetcher)).resolves.toBeUndefined();
    expect(fetcher).toHaveBeenCalledWith('/api/v1/torrents/task%2Fwith%20space/stop', {
      method: 'POST',
      headers: { accept: 'application/json', 'content-type': 'application/json' },
    });
  });

  it('uses a structured conflict message from the service', async () => {
    const fetcher = vi.fn().mockResolvedValue(
      new Response(
        JSON.stringify({
          error: { code: 'task_not_running', message: 'torrent task is not running' },
        }),
        { status: 409, headers: { 'content-type': 'application/json' } },
      ),
    );

    await expect(stopTorrent('finished-task', fetcher)).rejects.toThrow(
      'torrent task is not running',
    );
  });

  it('falls back when an error response is not valid JSON', async () => {
    const fetcher = vi.fn().mockResolvedValue(new Response('broken', { status: 500 }));

    await expect(stopTorrent('task-123', fetcher)).rejects.toThrow(
      'Could not stop torrent (500)',
    );
  });

  it('rejects an empty task id without making a request', async () => {
    const fetcher = vi.fn();

    await expect(stopTorrent('', fetcher)).rejects.toThrow('Torrent task id is required');
    expect(fetcher).not.toHaveBeenCalled();
  });
});
