import { describe, expect, it, vi } from 'vitest';
import {
  fetchTorrents,
  fileProgress,
  fetchTorrent,
  formatBytes,
  formatByteRate,
  estimateEtaSeconds,
  countTorrentsByFilter,
  filterTorrents,
  formatEta,
  hasLiveTorrents,
  torrentRefreshDelay,
  hasStoppableTorrents,
  hasRestartableTorrents,
  hasTorrentViewOverrides,
  summarizeTorrents,
  sortTorrents,
  torrentListLoaded,
  torrentListRefreshing,
  torrentListUnavailable,
  torrentCompletedBytes,
  torrentProgress,
  type TorrentSummary,
} from './torrents';

const runningTorrent: TorrentSummary = {
  id: 'ubuntu-24.04',
  name: 'ubuntu-24.04.iso',
  status: 'running',
  totalBytes: 1_000,
  downloadedBytes: 450,
  uploadedBytes: 25,
  leftBytes: 550,
  downloadBytesPerSecond: 1_500_000,
  uploadBytesPerSecond: 0,
  verifiedPieces: 4,
  selectedPieces: 10,
  connectedPeers: 3,
};

describe('torrent list snapshot state', () => {
  it('retains the last successful snapshot when the service becomes unavailable', () => {
    const ready = torrentListLoaded([runningTorrent]);
    expect(torrentListUnavailable(ready)).toEqual({
      connection: 'offline', torrents: [runningTorrent],
    });
  });

  it('does not invent a snapshot before the first successful response', () => {
    expect(torrentListUnavailable({ connection: 'loading' })).toEqual({
      connection: 'offline', torrents: undefined,
    });
  });

  it('keeps the snapshot visible during a manual refresh', () => {
    const ready = torrentListLoaded([runningTorrent]);
    expect(torrentListRefreshing(ready)).toEqual({
      connection: 'loading', torrents: [runningTorrent],
    });
  });
});

describe('fetchTorrents', () => {
  it('returns validated torrent summaries', async () => {
    const fetcher = vi.fn().mockResolvedValue(
      new Response(JSON.stringify([runningTorrent]), {
        status: 200,
        headers: { 'content-type': 'application/json' },
      }),
    );

    await expect(fetchTorrents(fetcher)).resolves.toEqual([runningTorrent]);
    expect(fetcher).toHaveBeenCalledWith('/api/v1/torrents', {
      headers: { accept: 'application/json' },
    });
  });

  it('rejects malformed API payloads', async () => {
    const fetcher = vi.fn().mockResolvedValue(
      new Response(JSON.stringify([{ ...runningTorrent, leftBytes: -1 }]), {
        status: 200,
      }),
    );

    await expect(fetchTorrents(fetcher)).rejects.toThrow('Invalid torrent list response');
  });

  it('accepts known stop reasons and rejects unknown values', async () => {
    const stopped = { ...runningTorrent, status: 'stopped', stopReason: 'service_shutdown' };
    const validFetcher = vi.fn().mockResolvedValue(
      new Response(JSON.stringify([stopped]), { status: 200 }),
    );
    await expect(fetchTorrents(validFetcher)).resolves.toEqual([stopped]);

    const invalidFetcher = vi.fn().mockResolvedValue(
      new Response(JSON.stringify([{ ...stopped, stopReason: 'crashed' }]), { status: 200 }),
    );
    await expect(fetchTorrents(invalidFetcher)).rejects.toThrow('Invalid torrent list response');
  });

  it('rejects impossible piece progress in a list response', async () => {
    const fetcher = vi.fn().mockResolvedValue(
      new Response(
        JSON.stringify([{ ...runningTorrent, verifiedPieces: 11, selectedPieces: 10 }]),
        { status: 200 },
      ),
    );

    await expect(fetchTorrents(fetcher)).rejects.toThrow('Invalid torrent list response');
  });

  it('rejects non-success responses', async () => {
    const fetcher = vi.fn().mockResolvedValue(new Response('unavailable', { status: 503 }));

    await expect(fetchTorrents(fetcher)).rejects.toThrow('Torrent list request failed: 503');
  });
});

describe('fetchTorrent', () => {
  it.each(['resolving_metadata', 'waiting_for_retry', 'failed', 'stopped'] as const)(
    'loads %s metadata details without a resolved download path', async (status) => {
      const detail = {
        ...runningTorrent, status, startedAt: 1_700_000_000,
        downloadPath: null, sourceType: 'magnet', protocol: 'unknown',
        pieceSize: 0, fileCount: 0, private: false,
        totalBytes: 0, downloadedBytes: 0, uploadedBytes: 0, leftBytes: 0,
        verifiedPieces: 0, selectedPieces: 0, connectedPeers: 0,
        trackers: [], peers: [], peerDiagnostics: [], files: [],
        ...(status === 'failed' ? { error: 'metadata peers exhausted' } : {}),
      };
      const fetcher = vi.fn().mockResolvedValue(Response.json(detail));
      await expect(fetchTorrent('pending-task', fetcher)).resolves.toEqual(detail);
    },
  );

  it.each([undefined, '', 123])('rejects invalid downloadPath %s', async (downloadPath) => {
    const detail = {
      ...runningTorrent, startedAt: 1_700_000_000, downloadPath,
      sourceType: 'magnet', protocol: 'unknown', pieceSize: 0,
      fileCount: 0, private: false, trackers: [], peers: [],
      peerDiagnostics: [], files: [],
    };
    const fetcher = vi.fn().mockResolvedValue(Response.json(detail));
    await expect(fetchTorrent('task', fetcher)).rejects.toThrow('Invalid torrent detail response');
  });

  it('loads one validated task using an encoded id', async () => {
    const detail = {
      ...runningTorrent,
      startedAt: 1_700_000_000,
      downloadPath: '/downloads/ubuntu-24.04.iso',
      sourceType: 'magnet',
      pieceSize: 256 * 1024,
      fileCount: 1,
      private: false,
      protocol: 'v1',
      trackers: [{
        url: 'https://tracker.example', status: 'working', source: 'public', tier: 0,
        seeders: 12, leechers: 34, downloaded: 56, returnedPeers: 8,
        nextAnnounceAt: 1_700_001_800, message: null,
      }],
      peers: [{ address: '127.0.0.1:6881', peerId: '00'.repeat(20) }],
      peerDiagnostics: [{
        observedAt: 1_700_000_001,
        source: 'manual',
        endpoint: '127.0.0.1:6881',
        status: 'queued',
        message: 'manual peer queued for connection',
      }],
      files: [{ path: 'ubuntu.iso', size: 1_000 }],
      verifiedPieces: 4,
      selectedPieces: 10,
    };
    const fetcher = vi.fn().mockResolvedValue(
      new Response(JSON.stringify(detail), { status: 200 }),
    );

    await expect(fetchTorrent('task/with space', fetcher)).resolves.toEqual(detail);
    expect(fetcher).toHaveBeenCalledWith('/api/v1/torrents/task%2Fwith%20space', {
      headers: { accept: 'application/json' },
    });
  });

  it('rejects malformed tracker swarm counters', async () => {
    const detail = {
      ...runningTorrent,
      startedAt: 1_700_000_000,
      downloadPath: '/downloads/ubuntu.iso',
      sourceType: 'torrent_file',
      pieceSize: 256,
      fileCount: 1,
      private: false,
      protocol: 'v1',
      trackers: [{ url: 'udp://tracker.example:80', status: 'working', seeders: -1 }],
      peers: [], peerDiagnostics: [], files: [],
    };
    const fetcher = vi.fn().mockResolvedValue(new Response(JSON.stringify(detail), { status: 200 }));
    await expect(fetchTorrent('task', fetcher)).rejects.toThrow('Invalid torrent detail response');
  });

  it('rejects an invalid detail payload', async () => {
    const fetcher = vi.fn().mockResolvedValue(
      new Response(JSON.stringify(runningTorrent), { status: 200 }),
    );

    await expect(fetchTorrent('task-123', fetcher)).rejects.toThrow(
      'Invalid torrent detail response',
    );
  });

  it('rejects a detail response without a download path', async () => {
    const fetcher = vi.fn().mockResolvedValue(
      new Response(
        JSON.stringify({
          ...runningTorrent,
          startedAt: 1_700_000_000,
          sourceType: 'magnet',
          verifiedPieces: 4,
          selectedPieces: 10,
        }),
        { status: 200 },
      ),
    );

    await expect(fetchTorrent('task-123', fetcher)).rejects.toThrow(
      'Invalid torrent detail response',
    );
  });

  it('rejects an unknown source type from the API', async () => {
    const fetcher = vi.fn().mockResolvedValue(
      new Response(
        JSON.stringify({
          ...runningTorrent,
          startedAt: 1_700_000_000,
          downloadPath: '/downloads/ubuntu.iso',
          sourceType: 'ftp',
          verifiedPieces: 4,
          selectedPieces: 10,
        }),
        { status: 200 },
      ),
    );

    await expect(fetchTorrent('task-123', fetcher)).rejects.toThrow(
      'Invalid torrent detail response',
    );
  });

  it('rejects impossible piece progress', async () => {
    const fetcher = vi.fn().mockResolvedValue(
      new Response(
        JSON.stringify({
          ...runningTorrent,
          startedAt: 1_700_000_000,
          downloadPath: '/downloads/ubuntu.iso',
          sourceType: 'magnet',
          verifiedPieces: 11,
          selectedPieces: 10,
        }),
        { status: 200 },
      ),
    );

    await expect(fetchTorrent('task-123', fetcher)).rejects.toThrow(
      'Invalid torrent detail response',
    );
  });

  it('reports a missing task', async () => {
    const fetcher = vi.fn().mockResolvedValue(new Response('missing', { status: 404 }));

    await expect(fetchTorrent('missing', fetcher)).rejects.toThrow(
      'Torrent detail request failed: 404',
    );
  });
});

describe('torrent presentation', () => {
  it('derives verified bytes from remaining bytes instead of cumulative traffic', () => {
    expect(torrentCompletedBytes({ ...runningTorrent, downloadedBytes: 2_000 })).toBe(450);
    expect(torrentCompletedBytes({ ...runningTorrent, leftBytes: 2_000 })).toBe(0);
  });

  it('derives progress from bytes left instead of cumulative traffic', () => {
    expect(torrentProgress({ ...runningTorrent, downloadedBytes: 2_000 })).toBe(45);
    expect(torrentProgress({ ...runningTorrent, leftBytes: 2_000 })).toBe(0);
  });

  it('keeps the final missing piece visible in both task and overview progress', () => {
    const torrent = { ...runningTorrent, totalBytes: 1_123_194_712, leftBytes: 1_218_392 };
    expect(torrentProgress(torrent)).toBe(99.89);
    expect(summarizeTorrents([torrent]).completionPercent).toBe(99.89);
  });

  it('reserves 100 percent for zero remaining bytes, including tiny remainders', () => {
    const torrent = { ...runningTorrent, totalBytes: 1_000_000_000_000, leftBytes: 1 };
    expect(torrentProgress(torrent)).toBe(99.99);
    expect(summarizeTorrents([torrent, { ...torrent, leftBytes: 0 }]).completionPercent).toBe(99.99);
    expect(torrentProgress({ ...torrent, leftBytes: 0 })).toBe(100);
    expect(summarizeTorrents([{ ...torrent, leftBytes: 0 }]).completionPercent).toBe(100);
  });

  it('handles an empty completed torrent and formats rates', () => {
    expect(
      torrentProgress({ ...runningTorrent, status: 'completed', totalBytes: 0, leftBytes: 0 }),
    ).toBe(100);
    expect(formatByteRate(0)).toBe('0 B/s');
    expect(formatByteRate(1_500_000)).toBe('1.5 MB/s');
    expect(formatBytes(1_500_000)).toBe('1.5 MB');
  });

  it('estimates ETA without dividing by zero', () => {
    expect(estimateEtaSeconds(0, 0)).toBe(0);
    expect(estimateEtaSeconds(100, 0)).toBeNull();
    expect(estimateEtaSeconds(1_501, 1_000)).toBe(2);
  });

  it('formats ETA into compact units', () => {
    expect(formatEta(null)).toBe('—');
    expect(formatEta(0)).toBe('Done');
    expect(formatEta(90)).toBe('1m 30s');
    expect(formatEta(90_061)).toBe('1d 1h');
  });
});

describe('torrent polling', () => {
  it('polls quickly while an add request may still be registering its task', () => {
    expect(torrentRefreshDelay([], true)).toBe(250);
    expect(torrentRefreshDelay([], false)).toBeNull();
    expect(torrentRefreshDelay([runningTorrent], false)).toBe(1_000);
  });

  it('continues while metadata is resolving or a task is running or stopping', () => {
    expect(hasLiveTorrents([{ ...runningTorrent, status: 'resolving_metadata' }])).toBe(true);
    expect(hasLiveTorrents([runningTorrent])).toBe(true);
    expect(hasLiveTorrents([{ ...runningTorrent, status: 'stopping' }])).toBe(true);
  });

  it('offers bulk stop for resolving and waiting metadata tasks', () => {
    expect(hasStoppableTorrents([{ ...runningTorrent, status: 'resolving_metadata' }])).toBe(true);
    expect(hasStoppableTorrents([{ ...runningTorrent, status: 'waiting_for_retry' }])).toBe(true);
    expect(hasStoppableTorrents([runningTorrent])).toBe(true);
    expect(hasStoppableTorrents([{ ...runningTorrent, status: 'stopping' }])).toBe(true);
  });

  it('stops for an empty list or terminal tasks', () => {
    expect(hasLiveTorrents([])).toBe(false);
    expect(
      hasLiveTorrents([
        { ...runningTorrent, status: 'stopped' },
        { ...runningTorrent, id: 'done', status: 'completed' },
        { ...runningTorrent, id: 'failed', status: 'failed', error: 'peer failed' },
      ]),
    ).toBe(false);
  });

  it('finds only stopped or failed tasks as bulk restart candidates', () => {
    expect(hasRestartableTorrents([{ ...runningTorrent, status: 'stopped' }])).toBe(true);
    expect(hasRestartableTorrents([{ ...runningTorrent, status: 'failed' }])).toBe(true);
    expect(hasRestartableTorrents([{ ...runningTorrent, status: 'completed' }])).toBe(false);
    expect(hasRestartableTorrents([runningTorrent])).toBe(false);
    expect(hasRestartableTorrents([])).toBe(false);
  });
});

describe('torrent summary', () => {
  it('returns zero totals for an empty list', () => {
    expect(summarizeTorrents([])).toEqual({
      totalCount: 0,
      activeCount: 0,
      completionPercent: 0,
      remainingBytes: 0,
      downloadBytesPerSecond: 0,
      uploadBytesPerSecond: 0,
    });
  });

  it('counts running and stopping tasks and excludes terminal rates', () => {
    expect(
      summarizeTorrents([
        { ...runningTorrent, uploadBytesPerSecond: 10 },
        {
          ...runningTorrent,
          id: 'stopping',
          status: 'stopping',
          downloadBytesPerSecond: 500,
          uploadBytesPerSecond: 5,
        },
        {
          ...runningTorrent,
          id: 'done',
          status: 'completed',
          leftBytes: 0,
          downloadBytesPerSecond: 999,
          uploadBytesPerSecond: 999,
        },
      ]),
    ).toEqual({
      totalCount: 3,
      activeCount: 2,
      completionPercent: 63.33,
      remainingBytes: 1_100,
      downloadBytesPerSecond: 1_500_500,
      uploadBytesPerSecond: 15,
    });
  });

  it('caps an invalid remaining value at the task total', () => {
    const overview = summarizeTorrents([{ ...runningTorrent, leftBytes: 2_000 }]);
    expect(overview.remainingBytes).toBe(1_000);
    expect(overview.completionPercent).toBe(0);
  });

  it('treats only a non-empty set of completed zero-byte tasks as complete', () => {
    expect(
      summarizeTorrents([
        { ...runningTorrent, status: 'completed', totalBytes: 0, leftBytes: 0 },
      ]).completionPercent,
    ).toBe(100);
    expect(
      summarizeTorrents([
        { ...runningTorrent, status: 'stopped', totalBytes: 0, leftBytes: 0 },
      ]).completionPercent,
    ).toBe(0);
  });
});

describe('torrent filters', () => {
  const torrents = [
    runningTorrent,
    { ...runningTorrent, id: 'stopping', status: 'stopping' as const },
    { ...runningTorrent, id: 'stopped', status: 'stopped' as const },
    { ...runningTorrent, id: 'done', status: 'completed' as const },
    { ...runningTorrent, id: 'failed', status: 'failed' as const, error: 'peer failed' },
  ];

  it('keeps all tasks in the all view', () => {
    expect(filterTorrents(torrents, 'all')).toEqual(torrents);
  });

  it('groups running and stopping as active', () => {
    expect(filterTorrents(torrents, 'active').map(({ id }) => id)).toEqual([
      'ubuntu-24.04',
      'stopping',
    ]);
  });

  it('filters stopped, completed, and failed independently', () => {
    expect(filterTorrents(torrents, 'stopped').map(({ id }) => id)).toEqual(['stopped']);
    expect(filterTorrents(torrents, 'completed').map(({ id }) => id)).toEqual(['done']);
    expect(filterTorrents(torrents, 'failed').map(({ id }) => id)).toEqual(['failed']);
  });

  it('searches names and ids case-insensitively', () => {
    expect(filterTorrents(torrents, 'all', '  UBUNTU  ').map(({ id }) => id)).toEqual([
      'ubuntu-24.04',
      'stopping',
      'stopped',
      'done',
      'failed',
    ]);
    expect(filterTorrents(torrents, 'all', 'STOPPING').map(({ id }) => id)).toEqual([
      'stopping',
    ]);
  });

  it('combines text search with the selected status', () => {
    expect(filterTorrents(torrents, 'completed', 'ubuntu').map(({ id }) => id)).toEqual([
      'done',
    ]);
    expect(filterTorrents(torrents, 'failed', 'missing')).toEqual([]);
  });

  it('counts every filter from the complete task snapshot', () => {
    expect(countTorrentsByFilter(torrents)).toEqual({
      all: 5,
      active: 2,
      stopped: 1,
      completed: 1,
      failed: 1,
    });
  });

  it('returns zero counts for an empty snapshot', () => {
    expect(countTorrentsByFilter([])).toEqual({
      all: 0,
      active: 0,
      stopped: 0,
      completed: 0,
      failed: 0,
    });
  });

  it('detects whether the list view differs from its defaults', () => {
    expect(hasTorrentViewOverrides('all', '   ', 'service')).toBe(false);
    expect(hasTorrentViewOverrides('active', '', 'service')).toBe(true);
    expect(hasTorrentViewOverrides('all', 'ubuntu', 'service')).toBe(true);
    expect(hasTorrentViewOverrides('all', '', 'speed')).toBe(true);
  });
});

describe('torrent sorting', () => {
  const torrents = [
    { ...runningTorrent, id: 'b', name: 'Zulu.iso', leftBytes: 800, downloadBytesPerSecond: 20 },
    { ...runningTorrent, id: 'a', name: 'Alpha.iso', leftBytes: 100, downloadBytesPerSecond: 10 },
    { ...runningTorrent, id: 'c', name: 'Middle.iso', leftBytes: 500, downloadBytesPerSecond: 30 },
  ];

  it('preserves service order without returning the source array', () => {
    const sorted = sortTorrents(torrents, 'service');
    expect(sorted.map(({ id }) => id)).toEqual(['b', 'a', 'c']);
    expect(sorted).not.toBe(torrents);
  });

  it('sorts names ascending', () => {
    expect(sortTorrents(torrents, 'name').map(({ id }) => id)).toEqual(['a', 'c', 'b']);
  });

  it('sorts progress and download speed descending', () => {
    expect(sortTorrents(torrents, 'progress').map(({ id }) => id)).toEqual(['a', 'c', 'b']);
    expect(sortTorrents(torrents, 'speed').map(({ id }) => id)).toEqual(['c', 'b', 'a']);
  });

  it('sorts remaining bytes descending and breaks ties by task id', () => {
    const withTie = [
      ...torrents,
      { ...runningTorrent, id: 'd', leftBytes: 500 },
    ];
    expect(sortTorrents(withTie, 'remaining').map(({ id }) => id)).toEqual([
      'b',
      'c',
      'd',
      'a',
    ]);
  });
});

it('reports file progress and reserves 100 percent for completion', () => {
  expect(fileProgress({ size: 100 })).toBe('—');
  expect(fileProgress({ size: 100, completedBytes: 25 })).toBe('25%');
  expect(fileProgress({ size: 1000000, completedBytes: 999999 })).toBe('99.99%');
  expect(fileProgress({ size: 0, completedBytes: 0 })).toBe('100%');
});
