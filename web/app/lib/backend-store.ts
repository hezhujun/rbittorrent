import { mkdir, open, readFile, rename, unlink } from 'node:fs/promises';
import { dirname, resolve } from 'node:path';
import { randomUUID } from 'node:crypto';
import { configuredBackends } from './backend-config';

export type Backend = ReturnType<typeof configuredBackends>[number];
const storePath = () => resolve(process.env.RBITTORRENT_BACKENDS_FILE ?? '.rbittorrent-web/backends.json');
let pending: Promise<unknown> = Promise.resolve();
async function readSaved(): Promise<Backend[]> {
  try {
    const bytes = await readFile(storePath());
    if (bytes.length > 65536) throw new Error('Backend store too large');
    const entries: unknown = JSON.parse(bytes.toString());
    if (Array.isArray(entries) && entries.length === 0) return [];
    return configuredBackends(JSON.stringify(entries));
  } catch (error) {
    if (error && typeof error === 'object' && 'code' in error && error.code === 'ENOENT') return [];
    throw error;
  }
}
export async function availableBackends(): Promise<Backend[]> {
  const configured = configuredBackends();
  const saved = await readSaved();
  return [...configured, ...saved.filter((entry) => !configured.some((item) => item.id === entry.id))];
}
export function addBackend(name: string, url: string): Promise<Backend> {
  const operation = pending.then(async () => {
    const entry = configuredBackends(JSON.stringify([{ name, url }]))[0];
    const all = await availableBackends();
    if (all.some((item) => item.id === entry.id)) throw new Error('Backend already exists');
    if (all.length >= 32) throw new Error('At most 32 backend services are supported');
    const saved = await readSaved();
    const path = storePath();
    await mkdir(dirname(path), { recursive: true, mode: 0o700 });
    const temporary = `${path}.${randomUUID()}.tmp`;
    try {
      const file = await open(temporary, 'wx', 0o600);
      try {
        await file.writeFile(JSON.stringify([...saved, entry].map(({ name, url }) => ({ name, url }))));
        await file.sync();
      } finally { await file.close(); }
      await rename(temporary, path);
      const directory = await open(dirname(path), 'r');
      try { await directory.sync(); } finally { await directory.close(); }
    } finally { await unlink(temporary).catch(() => {}); }
    return entry;
  });
  pending = operation.catch(() => {});
  return operation;
}
