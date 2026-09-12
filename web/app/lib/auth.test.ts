import { afterEach, describe, expect, it, vi } from 'vitest';
import { apiFetch, changePassword, clearAuthToken, fetchAuthStatus, getAuthToken, login } from './auth';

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
      new Response(JSON.stringify({ token: 'abc123', expiresInSeconds: 86400 }), {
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

  it('replaces the session after changing the password', async () => {
    installWindow();
    const fetcher = vi.fn().mockResolvedValue(
      Response.json({ token: 'new-token', expiresInSeconds: 86400 }),
    );

    await expect(changePassword('old-secret', 'new-secret', fetcher)).resolves.toBeUndefined();
    expect(getAuthToken()).toBe('new-token');
    expect(fetcher).toHaveBeenCalledWith('/api/v1/auth/password', expect.objectContaining({
      method: 'PUT',
      body: JSON.stringify({ currentPassword: 'old-secret', newPassword: 'new-secret' }),
    }));
  });

  it('adds bearer authorization and clears it on unauthorized responses', async () => {
    installWindow();
    window.localStorage.setItem('rbittorrent.authToken', JSON.stringify({ token: 'abc123', expiresAt: Date.now() + 60_000 }));
    const fetcher = vi.spyOn(globalThis, 'fetch').mockResolvedValue(new Response('', { status: 401 }));

    await expect(apiFetch('/api/v1/torrents')).rejects.toThrow('Login required');

    const [, init] = fetcher.mock.calls[0];
    expect(new Headers(init?.headers).get('authorization')).toBe('Bearer abc123');
    expect(getAuthToken()).toBeUndefined();
  });

  it('removes an expired local session', () => {
    installWindow();
    window.localStorage.setItem('rbittorrent.authToken', JSON.stringify({ token: 'old', expiresAt: Date.now() - 1 }));

    expect(getAuthToken()).toBeUndefined();
    expect(window.localStorage.getItem('rbittorrent.authToken')).toBeNull();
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
