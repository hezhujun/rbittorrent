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
});
