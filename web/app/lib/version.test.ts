import { afterEach, expect, it, vi } from 'vitest';
import { GET } from '../version.json/route';
import { webBuildVersion } from './version';

afterEach(() => { vi.unstubAllEnvs(); vi.restoreAllMocks(); });

it('serves the frozen Web identity with no-store without querying the selected API', async () => {
  const fetcher = vi.spyOn(globalThis, 'fetch').mockRejectedValue(new Error('no backend access'));
  const response = GET();
  expect(response.status).toBe(200);
  expect(response.headers.get('cache-control')).toBe('no-store');
  expect(await response.json()).toEqual({ version: '0.0.0-test', commit: 'a'.repeat(40), dirty: true });
  expect(fetcher).not.toHaveBeenCalled();
  expect(Object.isFrozen(webBuildVersion)).toBe(true);
});

it('does not reinterpret runtime environment as build identity', async () => {
  vi.stubEnv('RBITTORRENT_VERSION', '9.9.9');
  vi.stubEnv('RBITTORRENT_COMMIT', 'b'.repeat(40));
  vi.stubEnv('RBITTORRENT_DIRTY', 'false');
  vi.stubEnv('GIT_DIR', '/does/not/exist');
  vi.stubEnv('RBITTORRENT_BACKENDS', '[{"name":"Other","url":"https://api.invalid"}]');
  expect(await GET().json()).toEqual(webBuildVersion);
});
