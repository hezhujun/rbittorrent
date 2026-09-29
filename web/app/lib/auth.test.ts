import { afterEach, describe, expect, it, vi } from 'vitest';
import { apiFetch, changePassword, clearAuthToken, fetchAuthStatus, getAuthToken, login, setAuthToken } from './auth';

import { setActiveBackend } from './backends';

const storage = new Map<string, string>();

describe('auth API helpers', () => {
  afterEach(() => {
    clearAuthToken();
    vi.restoreAllMocks();
    storage.clear();
    setActiveBackend('');
    vi.unstubAllGlobals();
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
    expect(window.dispatchEvent).toHaveBeenCalledWith(expect.objectContaining({ type: 'rbittorrent:auth-required' }));
  });

  it('does not let an old backend 401 clear or expire the selected backend session', async () => {
    installWindow();
    setActiveBackend('first'); setAuthToken('first-token');
    let finish!: (response: Response) => void;
    vi.spyOn(globalThis, 'fetch').mockImplementation(() => new Promise(resolve => { finish = resolve; }));
    const request = apiFetch('/api/v1/torrents');
    setActiveBackend('second'); setAuthToken('second-token');
    finish(new Response('', { status: 401 }));
    await expect(request).rejects.toThrow('Login required');
    expect(getAuthToken()).toBe('second-token');
    expect(getAuthToken('first')).toBeUndefined();
    expect(window.dispatchEvent).not.toHaveBeenCalled();
  });

  it('does not let a cancelled request 401 log out its backend', async () => {
    installWindow(); setAuthToken('current');
    const controller = new AbortController();
    let finish!: (response: Response) => void;
    vi.spyOn(globalThis, 'fetch').mockImplementation(() => new Promise(resolve => { finish = resolve; }));
    const request = apiFetch('/api/v1/torrents', { signal: controller.signal });
    controller.abort(); finish(new Response('', { status: 401 }));
    await expect(request).rejects.toThrow('Login required');
    expect(getAuthToken()).toBe('current');
    expect(window.dispatchEvent).not.toHaveBeenCalled();
  });

  it('does not let a superseded token 401 clear the replacement session', async () => {
    installWindow(); setAuthToken('old');
    let finish!: (response: Response) => void;
    vi.spyOn(globalThis, 'fetch').mockImplementation(() => new Promise(resolve => { finish = resolve; }));
    const request = apiFetch('/api/v1/torrents');
    setAuthToken('new'); finish(new Response('', { status: 401 }));
    await expect(request).rejects.toThrow('Login required');
    expect(getAuthToken()).toBe('new');
    expect(window.dispatchEvent).not.toHaveBeenCalled();
  });

  it.each(['login', 'password'])('keeps a late %s response in the initiating backend', async action => {
    installWindow(); setActiveBackend('first');
    let finish!: (response: Response) => void;
    const fetcher = vi.fn(() => new Promise<Response>(resolve => { finish = resolve; }));
    const request = action === 'login' ? login('secret', fetcher) : changePassword('old', 'new', fetcher);
    setActiveBackend('second'); setAuthToken('second-token');
    finish(Response.json({ token: 'first-token', expiresInSeconds: 86400 }));
    await request;
    expect(getAuthToken()).toBe('second-token');
    expect(getAuthToken('first')).toBe('first-token');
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
