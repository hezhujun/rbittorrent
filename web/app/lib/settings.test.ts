import { describe, expect, it, vi } from 'vitest';
import { fetchServiceSettings, normalizePublicTrackers, preparePublicTrackers, updateServiceSettings } from './settings';

describe('fetchServiceSettings', () => {
  it('returns a validated download directory', async () => {
    const fetcher = vi.fn().mockResolvedValue(new Response(
      JSON.stringify({ downloadDirectory: '/data/downloads', publicTrackers: ['udp://tracker.example:80/announce'], maxWorkingTrackers: 32, autoResumeInterrupted: true }), { status: 200 },
    ));
    await expect(fetchServiceSettings(fetcher)).resolves.toEqual({ downloadDirectory: '/data/downloads', publicTrackers: ['udp://tracker.example:80/announce'], maxWorkingTrackers: 32, autoResumeInterrupted: true });
  });

  it('rejects malformed and unsuccessful responses', async () => {
    const malformed = vi.fn().mockResolvedValue(new Response(JSON.stringify({ downloadDirectory: '' }), { status: 200 }));
    await expect(fetchServiceSettings(malformed)).rejects.toThrow('Invalid service settings response');
    const failed = vi.fn().mockResolvedValue(new Response(null, { status: 500 }));
    await expect(fetchServiceSettings(failed)).rejects.toThrow('Settings request failed: 500');
  });
});

describe('updateServiceSettings', () => {
  it('trims, removes blank lines, and deduplicates trackers before sending JSON', async () => {
    const fetcher = vi.fn().mockResolvedValue(new Response(JSON.stringify({ downloadDirectory: '/data', publicTrackers: ['https://tracker.example/announce'], maxWorkingTrackers: 48, autoResumeInterrupted: false }), { status: 200 }));
    await updateServiceSettings([
      ' https://tracker.example/announce ',
      '',
      '   ',
      'https://tracker.example/announce',
    ], 48, false, fetcher);
    expect(fetcher).toHaveBeenCalledWith('/api/v1/settings', expect.objectContaining({ method: 'PUT', body: JSON.stringify({ publicTrackers: ['https://tracker.example/announce'], maxWorkingTrackers: 48, autoResumeInterrupted: false }) }));
  });

  it('uses a structured service error message', async () => {
    const fetcher = vi.fn().mockResolvedValue(new Response(JSON.stringify({
      error: { code: 'invalid_settings', message: 'invalid public tracker URL: bad-value' },
    }), { status: 400 }));

    await expect(updateServiceSettings(['bad-value'], 32, true, fetcher))
      .rejects.toThrow('invalid public tracker URL: bad-value');
  });

  it('falls back to the response status for a non-JSON error', async () => {
    const fetcher = vi.fn().mockResolvedValue(new Response('bad request', { status: 400 }));

    await expect(updateServiceSettings(['bad-value'], 32, true, fetcher))
      .rejects.toThrow('Settings update failed: 400');
  });
});

describe('normalizePublicTrackers', () => {
  it('preserves first occurrence order', () => {
    expect(normalizePublicTrackers([' udp://one:80 ', 'https://two/announce', 'udp://one:80']))
      .toEqual(['udp://one:80', 'https://two/announce']);
  });

  it('keeps every unique tracker', () => {
    const trackers = Array.from({ length: 289 }, (_, index) => `udp://tracker-${index}.example:80`);

    expect(preparePublicTrackers(trackers)).toEqual({
      trackers,
      invalidCount: 0,
    });
  });

  it('omits unsupported tracker protocols and malformed URLs', () => {
    expect(preparePublicTrackers([
      'ftp://tracker.example/announce',
      'not-a-url',
      'udp://tracker.example:80/announce',
    ])).toEqual({
      trackers: ['udp://tracker.example:80/announce'],
      invalidCount: 2,
    });
  });

  it('accepts WebTorrent tracker URLs', () => {
    expect(normalizePublicTrackers(['wss://tracker.example/announce']))
      .toEqual(['wss://tracker.example/announce']);
  });
});
