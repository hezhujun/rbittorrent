import { describe, expect, it, vi } from 'vitest';

import { checkServiceHealth } from './health';

describe('checkServiceHealth', () => {
  it('reports online only for a successful ok response', async () => {
    const fetcher = vi.fn().mockResolvedValue(
      new Response(JSON.stringify({ status: 'ok' }), {
        status: 200,
        headers: { 'content-type': 'application/json' },
      }),
    );

    await expect(checkServiceHealth(fetcher)).resolves.toBe('online');
  });

  it('reports offline for an invalid payload', async () => {
    const fetcher = vi.fn().mockResolvedValue(
      new Response(JSON.stringify({ status: 'starting' }), { status: 200 }),
    );

    await expect(checkServiceHealth(fetcher)).resolves.toBe('offline');
  });

  it('reports offline when the request fails', async () => {
    const fetcher = vi.fn().mockRejectedValue(new Error('connection refused'));

    await expect(checkServiceHealth(fetcher)).resolves.toBe('offline');
  });
});
