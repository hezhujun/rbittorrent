import { createHash } from 'node:crypto';

export function configuredBackends(raw = process.env.RBITTORRENT_BACKENDS) {
  const entries: unknown = raw === undefined
    ? [{ name: 'Local service', url: 'http://127.0.0.1:3000' }]
    : JSON.parse(raw);
  if (!Array.isArray(entries) || entries.length === 0 || entries.length > 32) throw new Error('Configure 1–32 backends');
  const seen = new Set<string>();
  return entries.map((entry: unknown) => {
    if (!entry || typeof entry !== 'object' || !('name' in entry) || typeof entry.name !== 'string' || (!entry.name.trim() || entry.name.length > 80) || !('url' in entry) || (typeof entry.url !== 'string' || entry.url.length > 2048)) throw new Error('Invalid backend configuration');
    const url = new URL(entry.url);
    if (!['http:', 'https:'].includes(url.protocol) || url.username || url.password || url.search || url.hash || url.pathname !== '/') throw new Error('Backend URL must be an HTTP(S) origin without credentials');
    const id = createHash('sha256').update(url.origin).digest('hex');
    if (seen.has(id)) throw new Error('Duplicate backend URL');
    seen.add(id);
    return { id, name: entry.name.trim(), url: url.origin };
  });
}
