// Run after npm run build. Fixtures use isolated loopback ports.
import assert from 'node:assert/strict';
import { createServer } from 'node:http';
import { spawn } from 'node:child_process';
import { once } from 'node:events';
import { setTimeout as delay } from 'node:timers/promises';
import test from 'node:test';
import { mkdtemp, rm, readFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';

test('production serves compiled pages and preserves API requests and auth responses', async () => {
  const directory = await mkdtemp(join(tmpdir(), 'rb-production-'));
  const store = join(directory, 'backends.json');
  const requests = [];
  const api = createServer(async (req, res) => {
    let body = '';
    for await (const chunk of req) body += chunk;
    requests.push({ url: req.url, method: req.method, authorization: req.headers.authorization, body });
    if (req.url === '/api/v1/auth/login') {
      res.writeHead(401, { 'content-type': 'application/json' });
      res.end(JSON.stringify({ error: 'Invalid credentials' }));
    } else {
      res.writeHead(200, { 'content-type': 'application/json', 'set-cookie': 'fixture=ok; HttpOnly; SameSite=Strict' });
      res.end(JSON.stringify({ enabled: true }));
    }
  });
  const second = createServer((req, res) => {
    res.writeHead(200, { 'content-type': 'application/json' });
    res.end(JSON.stringify({ backend: 'second', authorization: req.headers.authorization, cookie: req.headers.cookie ?? null }));
  });
  let child;
  let exit;
  try {
    api.listen(0, '127.0.0.1');
    await once(api, 'listening');
    second.listen(0, '127.0.0.1');
    await once(second, 'listening');
    const reservation = createServer();
    reservation.listen(0, '127.0.0.1');
    await once(reservation, 'listening');
    const webPort = reservation.address().port;
    await new Promise(resolve => reservation.close(resolve));
    const apiUrl = `http://127.0.0.1:${api.address().port}`;
    child = spawn(process.execPath, ['node_modules/vinext/dist/cli.js', 'start', '--hostname', '127.0.0.1', '--port', String(webPort)], {
      cwd: new URL('..', import.meta.url), env: { ...process.env, RBITTORRENT_VERSION: 'runtime-override', RBITTORRENT_COMMIT: 'runtime-override', RBITTORRENT_DIRTY: 'false', GIT_DIR: '/nonexistent-runtime-git', RBITTORRENT_BACKENDS_FILE: store, RBITTORRENT_BACKENDS: JSON.stringify([{ name: 'First', url: apiUrl }, { name: 'Second', url: `http://127.0.0.1:${second.address().port}` }]) }, stdio: ['ignore', 'pipe', 'pipe'],
    });
    exit = once(child, 'exit');
    let logs = '';
    child.stdout.on('data', (chunk) => { logs += chunk; });
    child.stderr.on('data', (chunk) => { logs += chunk; });
    const base = `http://127.0.0.1:${webPort}`;
    let page;
    for (let attempt = 0; attempt < 60; attempt++) {
      if (child.exitCode !== null) throw new Error(logs);
      try { page = await fetch(base, { signal: AbortSignal.timeout(1000) }); break; } catch { await delay(100); }
    }
    assert.equal(page?.status, 200, logs);
    const html = await page.text();
    assert.match(html, /Checking access/);
    assert.doesNotMatch(html, /vite-rsc\/entry-browser|\/@vite\/client/);
    const beforeVersion = requests.length;
    const webVersionResponse = await fetch(base + '/version.json');
    assert.equal(webVersionResponse.status, 200);
    assert.equal(webVersionResponse.headers.get('cache-control'), 'no-store');
    const webVersion = await webVersionResponse.json();
    assert.deepEqual(Object.keys(webVersion).sort(), ['commit', 'dirty', 'version']);
    assert.equal(webVersion.version, (await readFile(new URL('../../VERSION', import.meta.url), 'utf8')).trim());
    assert.ok(webVersion.commit === null || /^[0-9a-f]{40}$/.test(webVersion.commit));
    assert.ok(webVersion.dirty === null || typeof webVersion.dirty === 'boolean');
    assert.equal(requests.length, beforeVersion, 'Web identity must not be forwarded to a backend');
    const status = await fetch(base+'/api/v1/auth/status?fixture=1', { headers: { authorization: 'Bearer fixture' } });
    assert.equal(status.status, 200);
    assert.deepEqual(await status.json(), { enabled: true });
    assert.equal(status.headers.get('set-cookie'), null);
    assert.deepEqual(requests.at(-1), { url:'/api/v1/auth/status?fixture=1', method:'GET', authorization:'Bearer fixture', body:'' });
    const catalog = await (await fetch(base + '/api/backends')).json();
    assert.equal(catalog.length, 2);
    assert.equal(catalog[1].url, undefined);
    const switched = await fetch(base + '/api/v1/health', { headers: { 'x-rbittorrent-backend': catalog[1].id, authorization: 'Bearer second', cookie: 'session=first' } });
    assert.deepEqual(await switched.json(), { backend: 'second', authorization: 'Bearer second', cookie: null });
    const unknown = await fetch(base + '/api/v1/health', { headers: { 'x-rbittorrent-backend': 'unknown' } });
    assert.equal(unknown.status, 400);
    const add = await fetch(base + '/api/backends', { method: 'POST', headers: { 'content-type': 'application/json', authorization: 'Bearer fixture' }, body: JSON.stringify({ name: 'Saved', url: 'https://saved.example' }) });
    assert.equal(add.status, 201);
    const saved = await add.json();
    assert.equal(saved.name, 'Saved');
    assert.equal((await (await fetch(base + '/api/backends')).json()).length, 3);
    assert.deepEqual(JSON.parse(await readFile(store, 'utf8')), [{ name: 'Saved', url: 'https://saved.example' }]);
    const anonymous = await fetch(base + '/api/backends', { method: 'POST', headers: { 'content-type': 'application/json' }, body: '{}' });
    assert.equal(anonymous.status, 401);
    const denied = await fetch(base+'/api/v1/auth/login', { method:'POST', headers:{'content-type':'application/json'}, body:'{"password":"fixture"}' });
    assert.equal(denied.status, 401, logs);
    assert.deepEqual(await denied.json(), { error:'Invalid credentials' });
    assert.equal(requests.at(-1).body, '{"password":"fixture"}');
    assert.equal(requests.at(-1).method, 'POST');
    const upload = await fetch(base+'/api/v1/torrents/upload', { method:'POST', body: new Uint8Array([0, 255, 1, 2]) });
    assert.equal(upload.status, 200);
    const count = requests.length;
    const oversized = await fetch(base+'/api/v1/torrents/upload', { method:'POST', body: new Uint8Array(4 * 1024 * 1024 + 1) });
    assert.equal(oversized.status, 413);
    assert.equal(requests.length, count);
    child.kill('SIGTERM'); await exit;
    child = spawn(process.execPath, ['node_modules/vinext/dist/cli.js', 'start', '--hostname', '127.0.0.1', '--port', String(webPort)], {
      cwd: new URL('..', import.meta.url), stdio: ['ignore', 'pipe', 'pipe'],
      env: { ...process.env, RBITTORRENT_BACKENDS_FILE: store, RBITTORRENT_BACKENDS: JSON.stringify([{ name: 'First', url: apiUrl }, { name: 'Second', url: `http://127.0.0.1:${second.address().port}` }]) },
    });
    exit = once(child, 'exit');
    child.stdout.on('data', (chunk) => { logs += chunk; });
    child.stderr.on('data', (chunk) => { logs += chunk; });
    let restored;
    for (let attempt = 0; attempt < 60; attempt++) {
      if (child.exitCode !== null) throw new Error(logs);
      try { restored = await (await fetch(base + '/api/backends')).json(); break; } catch { await delay(100); }
    }
    assert.equal(restored?.length, 3, logs);
    assert.deepEqual(restored[2], saved);
    second.closeAllConnections();
    await new Promise((resolve) => second.close(resolve));
    const offline = await fetch(base + '/api/v1/auth/status', { headers: { 'x-rbittorrent-backend': catalog[1].id }, signal: AbortSignal.timeout(5000) });
    assert.equal(offline.status, 502);
  } finally {
    if (child && child.exitCode === null) { child.kill('SIGTERM'); await exit; }
    second.closeAllConnections();
    await new Promise((resolve) => second.close(resolve));
    await rm(directory, { recursive: true, force: true });
    api.closeAllConnections();
    await new Promise((resolve) => api.close(resolve));
  }
});
