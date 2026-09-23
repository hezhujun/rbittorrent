import { configuredBackends } from '../../lib/backend-config';
import { addBackend, availableBackends } from '../../lib/backend-store';

const json = (body: unknown, status = 200) => Response.json(body, { status, headers: { 'cache-control': 'no-store' } });
export async function GET() {
  try {
    return json((await availableBackends()).map(({ id, name }) => ({ id, name })));
  } catch { return json({ error: 'Unable to read backend configuration' }, 503); }
}
export async function POST(request: Request) {
  if (request.headers.get('content-type')?.split(';')[0].trim() !== 'application/json') return json({ error: 'JSON required' }, 415);
  const origin = request.headers.get('origin');
  if (origin && origin !== new URL(request.url).origin) return json({ error: 'Cross-origin writes are not allowed' }, 403);
  const authorization = request.headers.get('authorization');
  if (!authorization?.startsWith('Bearer ')) return json({ error: 'Sign in to the default backend to add services' }, 401);
  try {
    const admin = configuredBackends()[0];
    const options = { cache: 'no-store' as const, redirect: 'error' as const, signal: AbortSignal.timeout(5000) };
    const status = await fetch(`${admin.url}/api/v1/auth/status`, options);
    const authStatus: unknown = await status.json();
    if (!status.ok || !authStatus || typeof authStatus !== 'object' || !('enabled' in authStatus) || authStatus.enabled !== true) return json({ error: 'The default backend must have authentication enabled' }, 403);
    const verified = await fetch(`${admin.url}/api/v1/settings`, { ...options, headers: { authorization } });
    if (!verified.ok) return json({ error: 'Default backend login required' }, verified.status === 401 ? 401 : 503);
    await verified.body?.cancel();
    const reader = request.body?.getReader();
    if (!reader) return json({ error: 'Request body required' }, 400);
    const chunks: Uint8Array[] = [];
    let size = 0;
    for (;;) {
      const chunk = await reader.read();
      if (chunk.done) break;
      size += chunk.value.byteLength;
      if (size > 4096) { await reader.cancel(); return json({ error: 'Request body too large' }, 413); }
      chunks.push(chunk.value);
    }
    let entry;
    try {
      const input = JSON.parse(Buffer.concat(chunks).toString());
      entry = configuredBackends(JSON.stringify([input]))[0];
    } catch { return json({ error: 'Enter a name and an HTTP(S) service origin without a path or credentials' }, 400); }
    try {
      const added = await addBackend(entry.name, entry.url);
      return json({ id: added.id, name: added.name }, 201);
    } catch (error) {
      if (error instanceof Error && ['Backend already exists', 'At most 32 backend services are supported'].includes(error.message)) return json({ error: error.message }, 409);
      return json({ error: 'Unable to save backend configuration' }, 503);
    }
  } catch { return json({ error: 'Default backend is unavailable' }, 503); }
}
