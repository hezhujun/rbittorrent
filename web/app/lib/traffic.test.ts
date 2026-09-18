import { describe, expect, it, vi } from 'vitest';
import { fetchTraffic } from './traffic';

describe('runtime traffic', () => {
  it('reads service totals independently of the task list', async () => {
    const fetcher = vi.fn().mockResolvedValue(Response.json({ downloadedBytes: 123, uploadedBytes: 45 }));
    expect(await fetchTraffic(undefined, fetcher)).toEqual({ downloadedBytes: 123, uploadedBytes: 45 });
    expect(fetcher).toHaveBeenCalledWith('/api/v1/traffic', { signal: undefined });
  });
  it('rejects missing or negative counters instead of displaying zero', async () => {
    for (const value of [{}, { downloadedBytes: -1, uploadedBytes: 0 }]) {
      await expect(fetchTraffic(undefined, vi.fn().mockResolvedValue(Response.json(value))))
        .rejects.toThrow('Invalid traffic counters');
    }
  });
  it('uses each process snapshot directly, including zero after a service restart', async () => {
    const fetcher = vi.fn()
      .mockResolvedValueOnce(Response.json({ downloadedBytes: 4096, uploadedBytes: 2048 }))
      .mockResolvedValueOnce(Response.json({ downloadedBytes: 0, uploadedBytes: 0 }));
    expect(await fetchTraffic(undefined, fetcher)).toEqual({ downloadedBytes: 4096, uploadedBytes: 2048 });
    expect(await fetchTraffic(undefined, fetcher)).toEqual({ downloadedBytes: 0, uploadedBytes: 0 });
  });
  it('forwards cancellation and reports an unavailable service', async () => {
    const controller = new AbortController();
    const fetcher = vi.fn().mockResolvedValue(new Response(null, { status: 503 }));
    await expect(fetchTraffic(controller.signal, fetcher)).rejects.toThrow('Traffic unavailable');
    expect(fetcher).toHaveBeenCalledWith('/api/v1/traffic', { signal: controller.signal });
  });
});
