import { describe, expect, it, vi } from 'vitest';
import { fetchServiceSettings, updateServiceSettings } from './settings';

describe('fetchServiceSettings', () => {
  it('returns a validated download directory', async () => {
    const fetcher = vi.fn().mockResolvedValue(new Response(
      JSON.stringify({ downloadDirectory: '/data/downloads', publicTrackers: ['udp://tracker.example:80/announce'], autoResumeInterrupted: true }), { status: 200 },
    ));
    await expect(fetchServiceSettings(fetcher)).resolves.toEqual({ downloadDirectory: '/data/downloads', publicTrackers: ['udp://tracker.example:80/announce'], autoResumeInterrupted: true });
  });

  it('rejects malformed and unsuccessful responses', async () => {
    const malformed = vi.fn().mockResolvedValue(new Response(JSON.stringify({ downloadDirectory: '' }), { status: 200 }));
    await expect(fetchServiceSettings(malformed)).rejects.toThrow('Invalid service settings response');
    const failed = vi.fn().mockResolvedValue(new Response(null, { status: 500 }));
    await expect(fetchServiceSettings(failed)).rejects.toThrow('Settings request failed: 500');
  });
});

describe('updateServiceSettings', () => {
  it('sends public trackers as JSON', async () => {
    const fetcher = vi.fn().mockResolvedValue(new Response(JSON.stringify({ downloadDirectory: '/data', publicTrackers: ['https://tracker.example/announce'], autoResumeInterrupted: false }), { status: 200 }));
    await updateServiceSettings(['https://tracker.example/announce'], false, fetcher);
    expect(fetcher).toHaveBeenCalledWith('/api/v1/settings', expect.objectContaining({ method: 'PUT', body: JSON.stringify({ publicTrackers: ['https://tracker.example/announce'], autoResumeInterrupted: false }) }));
  });
});
