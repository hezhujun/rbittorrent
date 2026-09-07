import { describe, expect, it, vi } from 'vitest';
import { restartTorrent } from './restart-torrent';

describe('restartTorrent', () => {
  it('posts to the encoded restart endpoint', async () => {
    const fetcher = vi.fn().mockResolvedValue(new Response(null, { status: 204 }));
    await expect(restartTorrent('task/one', fetcher)).resolves.toBeUndefined();
    expect(fetcher).toHaveBeenCalledWith('/api/v1/torrents/task%2Fone/restart', {
      method: 'POST', headers: { accept: 'application/json', 'content-type': 'application/json' },
    });
  });

  it('uses structured errors and a stable fallback', async () => {
    const structured = vi.fn().mockResolvedValue(new Response(
      JSON.stringify({ error: { code: 'task_active', message: 'active torrent task cannot be restarted' } }),
      { status: 409 },
    ));
    await expect(restartTorrent('one', structured)).rejects.toThrow('active torrent task cannot be restarted');
    const broken = vi.fn().mockResolvedValue(new Response('broken', { status: 500 }));
    await expect(restartTorrent('one', broken)).rejects.toThrow('Could not restart torrent (500)');
  });
});
