import { describe, it, expect, vi } from 'vitest';
import { fetchDiscovery, fetchDiscoveryDetail, fetchDiscoveryTrackerStats, updateDiscovery, downloadDiscovery, addDhtNode, discoveryMagnetLink } from './discovery';
import { fetchCollectorOptions, updateCollectorOptions } from './discovery';
import type { DiscoveryItem } from './discovery';
const id = 'a'.repeat(40);
const item: DiscoveryItem = { id, version: 'v1', v1Hash: id, v2Hash: null, name: 'test', totalBytes: 1, fileCount: 1, firstSeen: 1, lastSeen: 2, observations: 3, source: 'get_peers', status: 'ready', attempts: 1, nextRetryAt: 0, error: null };
describe('discovery API', () => {
  it('distinguishes zero seeders from unknown and validates source and timestamps', async () => {
    const stats = { seeders: 0, leechers: 3, source: 'udp://tracker.example:80', checkedAt: 10, retryAt: 310, status: 'ok' };
    const fetcher = vi.fn(async () => Response.json(stats));
    expect(await fetchDiscoveryTrackerStats(id, fetcher)).toEqual(stats);
    expect(fetcher.mock.calls[0]).toBeDefined();
    const unknown = { seeders: null, leechers: null, source: null, checkedAt: 10, retryAt: 70, status: 'unknown' };
    expect(await fetchDiscoveryTrackerStats(id, async () => Response.json(unknown))).toEqual(unknown);
    for (const bad of [{ ...stats, seeders: -1 }, { ...stats, source: null }, { ...stats, checkedAt: null }, { ...stats, status: 'unknown' }, { ...stats, seeders: 4294967296 }, { ...unknown, status: 'invented' }]) {
      await expect(fetchDiscoveryTrackerStats(id, async () => Response.json(bad))).rejects.toThrow('Invalid Tracker');
    }
  });
  it('cancels statistics requests when the detail is closed', async () => {
    const controller = new AbortController();
    const fetcher = vi.fn((_url: RequestInfo | URL, init?: RequestInit) => new Promise<Response>((_resolve, reject) => {
      init!.signal!.addEventListener('abort', () => reject(init!.signal!.reason));
    }));
    const result = fetchDiscoveryTrackerStats(id, fetcher, controller.signal);
    controller.abort();
    await expect(result).rejects.toBeDefined();
    expect(fetcher.mock.calls[0][0]).toBe(`/api/v1/discovery/${id}/tracker-stats`);
  });
  it('builds v1, v2, and hybrid magnet links from exact hashes', () => {
    const v2 = 'b'.repeat(64);
    expect(discoveryMagnetLink(item)).toBe(`magnet:?xt=urn:btih:${id}&dn=test`);
    expect(discoveryMagnetLink({ ...item, id: v2, version: 'v2', v1Hash: null, v2Hash: v2 }))
      .toBe(`magnet:?xt=urn:btmh:1220${v2}&dn=test`);
    expect(discoveryMagnetLink({ ...item, version: 'hybrid', v2Hash: v2, name: 'test name' }))
      .toBe(`magnet:?xt=urn:btih:${id}&xt=urn:btmh:1220${v2}&dn=test%20name`);
    expect(discoveryMagnetLink({ ...item, version: 'unknown', v1Hash: null })).toBeUndefined();
  });
  it('validates all source switches and writes explicit booleans', async () => {
    const options = { dhtSniff: false, metadataFetch: false, lsd: false, pex: false, publicTracker: false, maxMetadataBytes: 4194304, metadataStorageBytes: null, failedRetentionDays: null };
    expect(await fetchCollectorOptions(async () => Response.json(options))).toEqual(options);
    await expect(fetchCollectorOptions(async () => Response.json({ ...options, pex: 'false' }))).rejects.toThrow('Invalid collector');
    await expect(fetchCollectorOptions(async () => Response.json({}))).rejects.toThrow('Invalid collector');
    const fetcher = vi.fn(async () => new Response(null, { status: 204 }));
    await updateCollectorOptions(options, fetcher);
    expect(fetcher).toHaveBeenCalledWith('/api/v1/settings/collector', expect.objectContaining({ method: 'PUT', body: JSON.stringify(options) }));
    for (const bad of [{ ...options, maxMetadataBytes: 0 }, { ...options, metadataStorageBytes: -1 }, { ...options, failedRetentionDays: 0 }]) {
      await expect(updateCollectorOptions(bad, fetcher)).rejects.toThrow('Invalid collector');
    }
  });
  it('accepts full v2 identities and verified aliases but rejects mismatched identity fields', async () => {
    const full = 'b'.repeat(64);
    const v2 = { ...item, id: full, version: 'v2', v1Hash: null, v2Hash: full };
    const response = (torrent: unknown) => async () => Response.json({ torrent, files: [], fileOffset: 0 });
    expect((await fetchDiscoveryDetail(full, 0, response(v2))).torrent.id).toBe(full);
    expect((await fetchDiscoveryDetail(full.slice(0, 40), 0, response(v2))).torrent.id).toBe(full);
    await expect(fetchDiscoveryDetail(id, 0, response(v2))).rejects.toThrow('Invalid discovery detail');
    await expect(fetchDiscoveryDetail(full, 0, response({ ...v2, v2Hash: id }))).rejects.toThrow('Invalid discovery detail');
    expect((await fetchDiscoveryDetail(full, 0, response({ ...item, version: 'hybrid', v2Hash: full }))).torrent.id).toBe(id);
  });
  it('validates list and status and encodes search', async () => {
    const fetcher = vi.fn(async (url: RequestInfo | URL) => Response.json(String(url).includes('/status') ? { enabled: true, udpAddress: '0.0.0.0:1234', active: 0, dropped: 0, error: null, goodNodes: 0, lastRoutingResponseAt: null, bootstrap: { outcome: 'not_started', steps: [] } } : { items: [item], total: 1, offset: 0 }));
    expect((await fetchDiscovery('a & b', 0, fetcher)).page.items[0].name).toBe('test');
    expect(String(fetcher.mock.calls[0][0])).toContain('q=a%20%26%20b');
  });
  it('cancels both search reads when the query is superseded', async () => {
    const controller = new AbortController();
    const signals: AbortSignal[] = [];
    const fetcher = vi.fn((_url: RequestInfo | URL, init?: RequestInit) => new Promise<Response>((_resolve, reject) => {
      const signal = init!.signal!; signals.push(signal);
      signal.addEventListener('abort', () => reject(signal.reason));
    }));
    const result = fetchDiscovery('linux', 0, fetcher, controller.signal);
    controller.abort();
    await expect(result).rejects.toBeDefined();
    expect(signals).toHaveLength(2);
    expect(signals.every(signal => signal.aborted)).toBe(true);
  });
  it('rejects malformed server data and non-2xx responses', async () => {
    await expect(fetchDiscovery('', 0, async () => Response.json({}))).rejects.toThrow('Invalid discovery');
    await expect(fetchDiscovery('', 0, async () => Response.json({ error: { message: 'offline' } }, { status: 503 }))).rejects.toThrow('offline');
    await expect(fetchDiscoveryDetail(id, 0, async () => Response.json({ torrent: { ...item, totalBytes: -1 }, files: [], fileOffset: 0 }))).rejects.toThrow('Invalid discovery');
  });
  it('waits for both reads to finish even when one fails', async () => {
    let release!: (response: Response) => void;
    const slow = new Promise<Response>(resolve => { release = resolve; });
    let settled = false;
    const result = fetchDiscovery('', 0, async url => String(url).includes('/status') ? slow : Response.json({}, { status: 503 }))
      .catch(() => { settled = true; });
    await new Promise(resolve => setTimeout(resolve, 0));
    expect(settled).toBe(false);
    release(Response.json({ enabled: true, udpAddress: '127.0.0.1:1', active: 0, dropped: 0, error: null, goodNodes: 0, lastRoutingResponseAt: null, bootstrap: { outcome: 'not_started', steps: [] } }));
    await result;
    expect(settled).toBe(true);
  });
  it('adds a node using JSON and only accepts a verified node response', async () => {
    const fetcher = vi.fn(async () => Response.json({ address: '[::1]:6881', nodeId: id }));
    expect((await addDhtNode(' [::1]:6881 ', fetcher)).nodeId).toBe(id);
    expect(fetcher).toHaveBeenCalledWith('/api/v1/dht/nodes', expect.objectContaining({ method: 'POST', body: '{"address":"[::1]:6881"}', headers: { 'content-type': 'application/json' } }));
    await expect(addDhtNode(' ', fetcher)).rejects.toThrow('Enter a DHT node');
    await expect(addDhtNode('node.example:6881', async () => Response.json({ address: 'node.example:6881', nodeId: 'bad' }))).rejects.toThrow('Invalid DHT node response');
    await expect(addDhtNode('node.example:6881', async () => Response.json({ error: { message: 'Node did not respond' } }, { status: 422 }))).rejects.toThrow('Node did not respond');
  });
  it('validates IDs and sends JSON for mutations', async () => {
    const fetcher = vi.fn(async () => new Response(null, { status: 204 }));
    await updateDiscovery(false, fetcher);
    expect(fetcher).toHaveBeenCalledWith('/api/v1/discovery/status', expect.objectContaining({ method: 'PUT', body: '{"enabled":false}' }));
    await expect(downloadDiscovery('../bad', fetcher)).rejects.toThrow('Invalid discovery ID');
    expect(await downloadDiscovery(id, async () => Response.json({ id }))).toBe(id);
  });
});

it('rejects malformed bootstrap diagnostics', async () => {
  const status = { enabled: true, udpAddress: 'x', active: 0, dropped: 0, error: null, goodNodes: 1, lastRoutingResponseAt: null, bootstrap: { outcome: 'connected', steps: [] } };
  await expect(fetchDiscovery('', 0, async url => Response.json(String(url).includes('/status') ? status : { items: [], total: 0, offset: 0 }))).rejects.toThrow('Invalid discovery');
});

it('keeps a failed bootstrap separate from routing evidence and worker errors', async () => {
  const status = { enabled: true, udpAddress: 'x', active: 0, dropped: 0, error: 'worker failure', goodNodes: 2, lastRoutingResponseAt: 100,
    bootstrap: { outcome: 'timed_out', steps: [
      { stage: 'entry_query', endpoint: '127.0.0.1:6881', outcome: 'succeeded', elapsedMs: 2, error: null },
      { stage: 'lookup', endpoint: null, outcome: 'timed_out', elapsedMs: 19998, error: 'Overall budget exhausted' },
    ] } };
  const read = (value: unknown) => fetchDiscovery('', 0, async url => Response.json(String(url).includes('/status') ? value : { items: [], total: 0, offset: 0 }));
  expect((await read(status)).status).toEqual(status);
  for (const value of [
    { ...status, goodNodes: -1 }, { ...status, lastRoutingResponseAt: 'today' },
    { ...status, bootstrap: { ...status.bootstrap, steps: [{ ...status.bootstrap.steps[0], elapsedMs: -1 }] } },
    { ...status, bootstrap: { ...status.bootstrap, steps: [{ ...status.bootstrap.steps[0], stage: 'unknown' }] } },
  ]) await expect(read(value)).rejects.toThrow('Invalid discovery');
});
