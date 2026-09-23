import { mkdtemp, readFile, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { afterEach, beforeEach, expect, it, vi } from 'vitest';
import { addBackend, availableBackends } from './backend-store';
import { POST } from '../api/backends/route';
let directory: string;
beforeEach(async () => {
  directory = await mkdtemp(join(tmpdir(), 'rb-backends-'));
  vi.stubEnv('RBITTORRENT_BACKENDS_FILE', join(directory, 'backends.json'));
  vi.stubEnv('RBITTORRENT_BACKENDS', '[{"name":"Default","url":"http://127.0.0.1:3000"}]');
});
afterEach(async () => { vi.restoreAllMocks(); vi.unstubAllEnvs(); await rm(directory, { recursive: true, force: true }); });
it('persists concurrent additions and rereads records without overwriting duplicates', async () => {
  await Promise.all([addBackend('A', 'https://a.example'), addBackend('B', 'https://b.example')]);
  expect((await availableBackends()).map((entry) => entry.name)).toEqual(['Default', 'A', 'B']);
  await expect(addBackend('Duplicate', 'https://a.example/')).rejects.toThrow('already exists');
  expect(JSON.parse(await readFile(join(directory, 'backends.json'), 'utf8'))).toHaveLength(2);
});
it('does not overwrite damaged persistent state', async () => {
  await writeFile(join(directory, 'backends.json'), 'damaged');
  await expect(addBackend('A', 'https://a.example')).rejects.toThrow();
  expect(await readFile(join(directory, 'backends.json'), 'utf8')).toBe('damaged');
});
function request(headers: Record<string, string> = {}, body = '{"name":"A","url":"https://a.example"}') {
  return new Request('https://web.example/api/backends', { method: 'POST', headers: { 'content-type': 'application/json', ...headers }, body });
}
it('rejects anonymous and cross-origin registration before contacting any backend', async () => {
  const fetcher = vi.spyOn(globalThis, 'fetch');
  expect((await POST(request())).status).toBe(401);
  expect((await POST(request({ origin: 'https://evil.example', authorization: 'Bearer test' }))).status).toBe(403);
  expect(fetcher).not.toHaveBeenCalled();
});
it('requires authenticated default backend, never trusts the selected target', async () => {
  const fetcher = vi.spyOn(globalThis, 'fetch').mockResolvedValueOnce(Response.json({ enabled: true })).mockResolvedValueOnce(new Response('', { status: 401 }));
  expect((await POST(request({ authorization: 'Bearer invalid' }))).status).toBe(401);
  expect(fetcher.mock.calls[1][0]).toBe('http://127.0.0.1:3000/api/v1/settings');
  expect(await availableBackends()).toHaveLength(1);
});
it('saves authorized registrations, rejects invalid destinations and oversized bodies', async () => {
  vi.spyOn(globalThis, 'fetch').mockImplementation(async (input) => String(input).endsWith('/status') ? Response.json({ enabled: true }) : Response.json({}));
  expect((await POST(request({ authorization: 'Bearer valid' }))).status).toBe(201);
  expect((await availableBackends())[1].name).toBe('A');
  expect((await POST(request({ authorization: 'Bearer valid' }, '{"name":"bad","url":"file:///etc/passwd"}'))).status).toBe(400);
  expect((await POST(request({ authorization: 'Bearer valid' }, ' '.repeat(4097)))).status).toBe(413);
});
