import { webBuildVersion } from '../lib/version';

export const dynamic = 'force-dynamic';

// This is the Web build identity. /api/v1/version belongs to the selected API.
export function GET() {
  return Response.json(webBuildVersion, { headers: { 'cache-control': 'no-store' } });
}
