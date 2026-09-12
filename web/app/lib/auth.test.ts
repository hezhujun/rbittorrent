import { afterEach, describe, expect, it, vi } from 'vitest';
import { apiFetch, clearAuthToken, fetchAuthStatus, getAuthToken, login } from './auth';

const storage = new Map<string, string>();

describe('auth API helpers', () => {
  afterEach(() => {
    clearAuthToken();
    vi.restoreAllMocks();
    storage.clear();
  });

  it('validates auth status responses', async () => {
    const fetcher = vi.fn().mockResolvedValue(
      new Response(JSON.stringify({ enabled: true }), {
        status: 200,
        headers: { 'content-type': 'application/json' },
      }),
    );

    await expect(fetchAuthStatus(fetcher)).resolves.toEqual({ enabled: true });
  });

  it('stores the token returned by login', async () => {
    installWindow();
    const fetcher = vi.fn().mockResolvedValue(
      new Response(JSON.stringify({ token: 'abc123' }), {
        status: 200,
        headers: { 'content-type': 'application/json' },
      }),
    );

    await expect(login('secret', fetcher)).resolves.toBe('abc123');
    expect(getAuthToken()).toBe('abc123');
    expect(fetcher).toHaveBeenCalledWith('/api/v1/auth/login', expect.objectContaining({
      method: 'POST',
      body: JSON.stringify({ password: 'secret' }),
    }));
  });

  it('adds bearer authorization and clears it on unauthorized responses', async () => {
    installWindow();
    window.localStorage.setItem('rbittorrent.authToken', 'abc123');
    const fetcher = vi.spyOn(globalThis, 'fetch').mockResolvedValue(new Response('', { status: 401 }));

    await expect(apiFetch('/api/v1/torrents')).rejects.toThrow('Login required');

    const [, init] = fetcher.mock.calls[0];
    expect(new Headers(init?.headers).get('authorization')).toBe('Bearer abc123');
    expect(getAuthToken()).toBeUndefined();
  });
});

function installWindow() {
  vi.stubGlobal('window', {
    localStorage: {
      getItem: (key: string) => storage.get(key) ?? null,
      setItem: (key: string, value: string) => storage.set(key, value),
      removeItem: (key: string) => storage.delete(key),
    },
    dispatchEvent: vi.fn(),
  });
}
