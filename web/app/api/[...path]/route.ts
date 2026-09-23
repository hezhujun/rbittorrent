import { availableBackends } from '../../lib/backend-store';
import { backendHeader } from '../../lib/backends';
// Vite's dev proxy does not exist in the production server.
const maximumBodyBytes = 4 * 1024 * 1024;
const hopHeaders = ['connection', 'keep-alive', 'proxy-authenticate', 'proxy-authorization', 'te', 'trailer', 'transfer-encoding', 'upgrade'];

function forwardedHeaders(source: Headers): Headers {
  const headers = new Headers(source);
  for (const name of (headers.get('connection') ?? '').split(',')) {
    if (name.trim()) headers.delete(name.trim());
  }
  for (const name of hopHeaders) headers.delete(name);
  headers.delete('host');
  headers.delete('content-length');
  return headers;
}

async function proxy(request: Request): Promise<Response> {
  let backends;
  try { backends = await availableBackends(); } catch { return new Response('Invalid backend configuration', { status: 503 }); }
  const selected = request.headers.get(backendHeader);
  const backend = selected === null ? backends[0] : backends.find((entry) => entry.id === selected);
  if (!backend) return new Response('Unknown backend service', { status: 400 });
  const url = new URL(request.url);
  const headers = forwardedHeaders(request.headers);
  headers.delete(backendHeader);
  headers.delete('cookie');
  let body: ArrayBuffer | undefined;
  if (request.body && request.method !== 'GET' && request.method !== 'HEAD') {
    // Bounded buffering also lets Node fetch forward 401 responses for POSTs
    // without attempting to replay a non-replayable incoming stream.
    const reader = request.body.getReader();
    const chunks: Uint8Array[] = [];
    let size = 0;
    for (;;) {
      const chunk = await reader.read();
      if (chunk.done) break;
      size += chunk.value.byteLength;
      if (size > maximumBodyBytes) {
        await reader.cancel();
        return new Response('Request body too large', { status: 413 });
      }
      chunks.push(chunk.value);
    }
    const bytes = new Uint8Array(size);
    let offset = 0;
    for (const chunk of chunks) { bytes.set(chunk, offset); offset += chunk.byteLength; }
    body = bytes.buffer;
  }
  try {
    const response = await fetch(`${backend.url}${url.pathname}${url.search}`, {
      method: request.method, headers, body, redirect: 'manual', cache: 'no-store',
      signal: AbortSignal.any([request.signal, AbortSignal.timeout(30_000)]),
    });
    const responseHeaders = forwardedHeaders(response.headers);
    // fetch decodes content encoding; never forward its stale encoding/length.
    responseHeaders.delete('content-encoding');
    responseHeaders.delete('set-cookie');
    responseHeaders.set('cache-control', 'no-store');
    return new Response(response.body, { status: response.status, headers: responseHeaders });
  } catch {
    return new Response('Service unavailable', { status: 502 });
  }
}

export { proxy as GET, proxy as HEAD, proxy as POST, proxy as PUT, proxy as PATCH, proxy as DELETE, proxy as OPTIONS };
