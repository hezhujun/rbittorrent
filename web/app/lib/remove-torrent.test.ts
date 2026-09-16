import { describe, expect, it, vi } from 'vitest';
import { removeTorrent } from './remove-torrent';

describe('removeTorrent', () => {
  it('deletes the encoded task resource', async () => {
    const fetcher = vi.fn().mockResolvedValue(new Response(null, { status: 204 }));

    await expect(removeTorrent('task/with space', fetcher)).resolves.toBeUndefined();
    expect(fetcher).toHaveBeenCalledWith('/api/v1/torrents/task%2Fwith%20space', {
      method: 'DELETE',
      headers: { accept: 'application/json' },
    });
  });

  it('sends file deletion only after explicit selection', async () => {
    const fetcher = vi.fn().mockResolvedValue(new Response(null, { status: 204 }));
    await removeTorrent('done', fetcher, true);
    expect(fetcher).toHaveBeenCalledWith('/api/v1/torrents/done?deleteFiles=true', {
      method: 'DELETE', headers: { accept: 'application/json' },
    });
  });

  it('uses the structured active-task conflict message', async () => {
    const fetcher = vi.fn().mockResolvedValue(
      new Response(
        JSON.stringify({
          error: { code: 'task_active', message: 'active torrent task cannot be removed' },
        }),
        { status: 409, headers: { 'content-type': 'application/json' } },
      ),
    );

    await expect(removeTorrent('active', fetcher)).rejects.toThrow(
      'active torrent task cannot be removed',
    );
  });

  it('falls back for an invalid error response', async () => {
    const fetcher = vi.fn().mockResolvedValue(new Response('broken', { status: 500 }));
    await expect(removeTorrent('done', fetcher)).rejects.toThrow('Could not remove task (500)');
  });
});
