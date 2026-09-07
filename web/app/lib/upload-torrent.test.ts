import { describe, expect, it, vi } from 'vitest';
import { uploadTorrent, validateTorrentFile } from './upload-torrent';

function torrentFile(name = 'sample.torrent', size = 3): File {
  return { name, size } as File;
}

describe('uploadTorrent', () => {
  it('accepts a non-empty torrent at the exact local size limit', () => {
    expect(() => validateTorrentFile(torrentFile('SAMPLE.TORRENT', 4 * 1024 * 1024))).not.toThrow();
  });

  it('rejects invalid selections before an upload starts', () => {
    expect(() => validateTorrentFile(torrentFile('sample.txt'))).toThrow(
      'Choose a .torrent file',
    );
    expect(() => validateTorrentFile(torrentFile('sample.torrent', 0))).toThrow(
      'must not be empty',
    );
    expect(() =>
      validateTorrentFile(torrentFile('sample.torrent', 4 * 1024 * 1024 + 1)),
    ).toThrow('4 MiB or smaller');
  });

  it('uploads the raw file and returns its task id', async () => {
    const file = torrentFile();
    const fetcher = vi.fn().mockResolvedValue(new Response(JSON.stringify({ id: 'abc' }), { status: 201 }));
    await expect(uploadTorrent(file, fetcher)).resolves.toBe('abc');
    expect(fetcher).toHaveBeenCalledWith('/api/v1/torrents/upload', {
      method: 'POST',
      headers: { accept: 'application/json', 'content-type': 'application/x-bittorrent' },
      body: file,
    });
  });

  it('rejects the wrong extension, empty files, and oversized files locally', async () => {
    const fetcher = vi.fn();
    await expect(uploadTorrent(torrentFile('sample.txt'), fetcher)).rejects.toThrow('Choose a .torrent file');
    await expect(uploadTorrent(torrentFile('sample.torrent', 0), fetcher)).rejects.toThrow('must not be empty');
    await expect(uploadTorrent(torrentFile('sample.torrent', 4 * 1024 * 1024 + 1), fetcher)).rejects.toThrow('4 MiB or smaller');
    expect(fetcher).not.toHaveBeenCalled();
  });

  it('uses a structured service error', async () => {
    const fetcher = vi.fn().mockResolvedValue(new Response(
      JSON.stringify({ error: { code: 'invalid_torrent_file', message: 'invalid metainfo' } }),
      { status: 400 },
    ));
    await expect(uploadTorrent(torrentFile(), fetcher)).rejects.toThrow('invalid metainfo');
  });
});
