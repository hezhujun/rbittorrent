import { describe, expect, it, vi } from 'vitest';
import { fetchServiceSettings, hasTransferLimits, parseRateKiB, normalizePublicTrackers, preparePublicTrackers, updateServiceSettings } from './settings';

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


describe('global transfer limits', () => {
  const base = { downloadDirectory: '/data', publicTrackers: [], maxWorkingTrackers: 32, autoResumeInterrupted: true };
  it('preserves known limits when reading settings and identifies old backends', async () => {
    const limits = { uploadLimitBytes: 1024, downloadLimitBytes: 4096 };
    const fetcher = vi.fn().mockResolvedValue(new Response(JSON.stringify({ ...base, ...limits })));
    expect(await fetchServiceSettings(fetcher)).toEqual({ ...base, ...limits });
    expect(hasTransferLimits(base)).toBe(false);
  });
  it('sends both validated byte limits with the other settings', async () => {
    const limits = { uploadLimitBytes: 1024, downloadLimitBytes: 0 };
    const fetcher = vi.fn().mockResolvedValue(new Response(JSON.stringify({ ...base, ...limits })));
    await expect(updateServiceSettings([], 32, true, fetcher, limits)).resolves.toEqual({ ...base, ...limits });
    expect(JSON.parse(fetcher.mock.calls[0][1].body)).toEqual({ publicTrackers: [], maxWorkingTrackers: 32, autoResumeInterrupted: true, ...limits });
  });
  it('does not claim success when an older backend ignores requested limits', async () => {
    const fetcher = vi.fn().mockResolvedValue(new Response(JSON.stringify(base)));
    await expect(updateServiceSettings([], 32, true, fetcher, { uploadLimitBytes: 1, downloadLimitBytes: 1 })).rejects.toThrow('does not support');
  });
  it('rejects malformed, negative, fractional and excessive API rates', async () => {
    for (const limits of [
      { uploadLimitBytes: 1 }, { uploadLimitBytes: null, downloadLimitBytes: 0 },
      { uploadLimitBytes: -1, downloadLimitBytes: 0 }, { uploadLimitBytes: 0.5, downloadLimitBytes: 0 },
      { uploadLimitBytes: 1073741825, downloadLimitBytes: 0 },
    ]) {
      const fetcher = vi.fn().mockResolvedValue(new Response(JSON.stringify({ ...base, ...limits })));
      await expect(fetchServiceSettings(fetcher)).rejects.toThrow('Invalid service settings');
    }
  });
  it('converts KiB/s exactly and accepts unlimited and byte-sized rates', () => {
    expect(parseRateKiB('0')).toBe(0);
    expect(parseRateKiB('1024')).toBe(1048576);
    expect(parseRateKiB('1.5')).toBe(1536);
    expect(parseRateKiB('0.0009765625')).toBe(1);
    expect(parseRateKiB('1048576')).toBe(1073741824);
    for (const value of ['', '-1', 'NaN', 'Infinity', '1e3', '1048577', '0.1', '01']) {
      expect(() => parseRateKiB(value)).toThrow();
    }
  });
  it('does not send invalid byte limits', async () => {
    const fetcher = vi.fn();
    await expect(updateServiceSettings([], 32, true, fetcher, { uploadLimitBytes: -1, downloadLimitBytes: 0 })).rejects.toThrow('Invalid transfer limits');
    expect(fetcher).not.toHaveBeenCalled();
  });
});
