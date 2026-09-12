export type AuthStatus = {
  enabled: boolean;
};

export type Fetcher = (input: RequestInfo | URL, init?: RequestInit) => Promise<Response>;

const tokenKey = 'rbittorrent.authToken';

export class UnauthorizedError extends Error {
  constructor() {
    super('Login required');
    this.name = 'UnauthorizedError';
  }
}

export function getAuthToken(): string | undefined {
  if (typeof window === 'undefined') return undefined;
  return window.localStorage.getItem(tokenKey) ?? undefined;
}

export function setAuthToken(token: string): void {
  window.localStorage.setItem(tokenKey, token);
}

export function clearAuthToken(): void {
  if (typeof window !== 'undefined') window.localStorage.removeItem(tokenKey);
}

export async function apiFetch(input: RequestInfo | URL, init: RequestInit = {}): Promise<Response> {
  const headers = new Headers(init.headers);
  const token = getAuthToken();
  if (token) headers.set('authorization', `Bearer ${token}`);
  const response = await fetch(input, { ...init, headers });
  if (response.status === 401) {
    clearAuthToken();
    window.dispatchEvent(new Event('rbittorrent:auth-required'));
    throw new UnauthorizedError();
  }
  return response;
}

export async function fetchAuthStatus(fetcher: Fetcher = fetch): Promise<AuthStatus> {
  const response = await fetcher('/api/v1/auth/status', { cache: 'no-store' });
  if (!response.ok) throw new Error(`Auth status request failed: ${response.status}`);
  const payload: unknown = await response.json();
  if (!isRecord(payload) || typeof payload.enabled !== 'boolean') {
    throw new Error('Invalid auth status response');
  }
  return { enabled: payload.enabled };
}

export async function login(password: string, fetcher: Fetcher = fetch): Promise<string> {
  const response = await fetcher('/api/v1/auth/login', {
    method: 'POST',
    headers: { 'content-type': 'application/json' },
    body: JSON.stringify({ password }),
  });
  if (!response.ok) throw new Error(response.status === 401 ? 'Incorrect password' : 'Login failed');
  const payload: unknown = await response.json();
  if (!isRecord(payload) || typeof payload.token !== 'string' || !payload.token) {
    throw new Error('Invalid login response');
  }
  setAuthToken(payload.token);
  return payload.token;
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null;
}
