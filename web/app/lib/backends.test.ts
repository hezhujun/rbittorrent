import { afterEach, expect, it, vi } from 'vitest';
import { configuredBackends } from './backend-config';
import { backendFetch, getActiveBackend, restoreBackendSelection, saveBackendSelection, setActiveBackend } from './backends';
import { getAuthToken, setAuthToken } from './auth';
import { GET } from '../api/[...path]/route';

afterEach(() => { setActiveBackend(''); vi.unstubAllGlobals(); vi.unstubAllEnvs(); vi.restoreAllMocks(); });
it('validates destinations and keeps identity stable across ordering and labels', () => {
  const first = configuredBackends('[{"name":"A","url":"https://a.example"}]')[0];
  expect(configuredBackends('[{"name":"Renamed","url":"https://a.example/"}]')[0].id).toBe(first.id);
  for (const url of ['file:///tmp/test', 'https://user:pass@example.com', 'https://example.com/path', 'https://example.com/?key=secret']) {
    expect(() => configuredBackends(JSON.stringify([{ name: 'bad', url }]))).toThrow();
  }
  expect(() => configuredBackends('[]')).toThrow();
});
it('isolates tokens and includes selection without cookies', async () => {
  const storage = new Map();
  vi.stubGlobal('window', { localStorage: { getItem: (key: string) => storage.get(key) ?? null, setItem: (key: string, value: string) => storage.set(key, value) } });
  setActiveBackend('a'); setAuthToken('token-a');
  setActiveBackend('b'); expect(getAuthToken()).toBeUndefined(); setAuthToken('token-b');
  setActiveBackend('a'); expect(getAuthToken()).toBe('token-a');
  const fetcher = vi.spyOn(globalThis, 'fetch').mockResolvedValue(Response.json({}));
  await backendFetch('/api/v1/health');
  expect(new Headers(fetcher.mock.calls[0][1]?.headers).get('x-rbittorrent-backend')).toBe('a');
  expect(fetcher.mock.calls[0][1]?.credentials).toBe('omit');
});
it('routes only configured IDs and removes cookies in both directions', async () => {
  vi.stubEnv('RBITTORRENT_BACKENDS', '[{"name":"A","url":"http://127.0.0.1:3000"},{"name":"B","url":"https://b.example"}]');
  const id = configuredBackends()[1].id;
  const fetcher = vi.spyOn(globalThis, 'fetch').mockResolvedValue(new Response('ok', { headers: { 'set-cookie': 'session=wrong' } }));
  const response = await GET(new Request('https://web.example/api/v1/torrents?q=1', { headers: { 'x-rbittorrent-backend': id, cookie: 'session=a', authorization: 'Bearer b' } }));
  expect(response.status).toBe(200); expect(response.headers.has('set-cookie')).toBe(false);
  expect(fetcher.mock.calls[0][0]).toBe('https://b.example/api/v1/torrents?q=1');
  const headers = new Headers(fetcher.mock.calls[0][1]?.headers);
  expect(headers.has('cookie')).toBe(false); expect(headers.has('x-rbittorrent-backend')).toBe(false); expect(headers.get('authorization')).toBe('Bearer b');
  const denied = await GET(new Request('https://web.example/api/v1/health', { headers: { 'x-rbittorrent-backend': 'https://arbitrary.example' } }));
  expect(denied.status).toBe(400); expect(fetcher).toHaveBeenCalledTimes(1);
});

it('restores selection and credentials after restart without redirecting an active page', () => {
  const persistent = new Map<string, string>();
  const temporary = new Map<string, string>();
  const storage = (values: Map<string, string>) => ({
    getItem: (key: string) => values.get(key) ?? null,
    setItem: (key: string, value: string) => { values.set(key, value); },
    removeItem: (key: string) => { values.delete(key); },
  });
  vi.stubGlobal('window', { localStorage: storage(persistent), sessionStorage: storage(temporary) });
  const entries = [{ id: 'a' }, { id: 'b' }];
  temporary.set('rbittorrent.backend', 'b');
  expect(restoreBackendSelection(entries)).toBe('b');
  setActiveBackend('b'); setAuthToken('token-b');
  saveBackendSelection('a');
  expect(getActiveBackend()).toBe('b');
  saveBackendSelection('b');
  temporary.clear(); setActiveBackend('');
  setActiveBackend(restoreBackendSelection(entries));
  expect(getActiveBackend()).toBe('b');
  expect(getAuthToken()).toBe('token-b');
  expect(restoreBackendSelection([{ id: 'a' }])).toBe('a');
  expect(persistent.get('rbittorrent.backend')).toBe('a');
});
