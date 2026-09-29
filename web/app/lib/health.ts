import { isHealthResponse } from './contracts/service';
import { backendFetch } from './backends';
export type ServiceHealth = 'checking' | 'online' | 'offline';

type Fetcher = (input: RequestInfo | URL, init?: RequestInit) => Promise<Response>;

export async function checkServiceHealth(
  fetcher: Fetcher = backendFetch,
  signal?: AbortSignal,
): Promise<Exclude<ServiceHealth, 'checking'>> {
  try {
    const response = await fetcher('/api/v1/health', { cache: 'no-store', ...(signal ? { signal } : {}) });
    if (!response.ok) return 'offline';
    const body: unknown = await response.json();
    return isHealthResponse(body) ? 'online' : 'offline';
  } catch {
    return 'offline';
  }
}
