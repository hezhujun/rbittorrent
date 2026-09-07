import { describe, expect, it, vi } from 'vitest';
import { fetchServiceSettings } from './settings';

describe('fetchServiceSettings', () => {
  it('returns a validated download directory', async () => {
    const fetcher = vi.fn().mockResolvedValue(new Response(
      JSON.stringify({ downloadDirectory: '/data/downloads' }), { status: 200 },
    ));
    await expect(fetchServiceSettings(fetcher)).resolves.toEqual({ downloadDirectory: '/data/downloads' });
  });

  it('rejects malformed and unsuccessful responses', async () => {
    const malformed = vi.fn().mockResolvedValue(new Response(JSON.stringify({ downloadDirectory: '' }), { status: 200 }));
    await expect(fetchServiceSettings(malformed)).rejects.toThrow('Invalid service settings response');
    const failed = vi.fn().mockResolvedValue(new Response(null, { status: 500 }));
    await expect(fetchServiceSettings(failed)).rejects.toThrow('Settings request failed: 500');
  });
});
