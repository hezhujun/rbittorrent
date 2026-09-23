import { backendFetch, getActiveBackend } from './backends';
export type AuthStatus = {
  enabled: boolean;
};

export type Fetcher = (input: RequestInfo | URL, init?: RequestInit) => Promise<Response>;

function tokenKey(backend = getActiveBackend()): string { return `rbittorrent.authToken${backend ? ':' + backend : ''}`; }
const sessionSeconds = 24 * 60 * 60;

type StoredSession = {
  token: string;
  expiresAt: number;
};

export class UnauthorizedError extends Error {
  constructor() {
    super('Login required');
    this.name = 'UnauthorizedError';
  }
}

export function getAuthToken(): string | undefined {
  if (typeof window === 'undefined') return undefined;
  const saved = window.localStorage.getItem(tokenKey());
  if (saved === null) return undefined;
  try {
    const session: unknown = JSON.parse(saved);
    if (!isRecord(session) || typeof session.token !== 'string' || typeof session.expiresAt !== 'number' || session.expiresAt <= Date.now()) {
      clearAuthToken();
      return undefined;
    }
    return session.token;
  } catch {
    clearAuthToken();
    return undefined;
  }
}

export function setAuthToken(token: string, expiresInSeconds = sessionSeconds, backend = getActiveBackend()): void {
  const session: StoredSession = { token, expiresAt: Date.now() + expiresInSeconds * 1000 };
  window.localStorage.setItem(tokenKey(backend), JSON.stringify(session));
}

export function clearAuthToken(): void {
  if (typeof window !== 'undefined') window.localStorage.removeItem(tokenKey());
}

export async function apiFetch(input: RequestInfo | URL, init: RequestInit = {}): Promise<Response> {
  const headers = new Headers(init.headers);
  const token = getAuthToken();
  if (token) headers.set('authorization', `Bearer ${token}`);
  const response = await backendFetch(input, { ...init, headers });
  if (response.status === 401) {
    clearAuthToken();
    window.dispatchEvent(new Event('rbittorrent:auth-required'));
    throw new UnauthorizedError();
  }
  return response;
}

export async function fetchAuthStatus(fetcher: Fetcher = backendFetch, signal?: AbortSignal): Promise<AuthStatus> {
  const response = await fetcher('/api/v1/auth/status', { cache: 'no-store', signal: signal ? AbortSignal.any([signal, AbortSignal.timeout(8000)]) : AbortSignal.timeout(8000) });
  if (!response.ok) throw new Error(`Auth status request failed: ${response.status}`);
  const payload: unknown = await response.json();
  if (!isRecord(payload) || typeof payload.enabled !== 'boolean') {
    throw new Error('Invalid auth status response');
  }
  return { enabled: payload.enabled };
}

export async function login(password: string, fetcher: Fetcher = backendFetch): Promise<string> {
  const response = await fetcher('/api/v1/auth/login', {
    method: 'POST',
    headers: { 'content-type': 'application/json' },
    body: JSON.stringify({ password }),
  });
  if (!response.ok) throw new Error(response.status === 401 ? 'Incorrect password' : 'Login failed');
  const payload: unknown = await response.json();
  if (!isSessionResponse(payload)) {
    throw new Error('Invalid login response');
  }
  setAuthToken(payload.token, payload.expiresInSeconds);
  return payload.token;
}

export async function changePassword(
  currentPassword: string,
  newPassword: string,
  fetcher: Fetcher = apiFetch,
): Promise<void> {
  const response = await fetcher('/api/v1/auth/password', {
    method: 'PUT',
    headers: { 'content-type': 'application/json' },
    body: JSON.stringify({ currentPassword, newPassword }),
  });
  const payload: unknown = await response.json().catch(() => undefined);
  if (!response.ok) {
    throw new Error(readErrorMessage(payload) ?? (response.status === 401 ? 'Current password is incorrect' : 'Password update failed'));
  }
  if (!isSessionResponse(payload)) throw new Error('Invalid password update response');
  setAuthToken(payload.token, payload.expiresInSeconds);
}

function isSessionResponse(value: unknown): value is { token: string; expiresInSeconds: number } {
  return isRecord(value)
    && typeof value.token === 'string'
    && value.token.length > 0
    && typeof value.expiresInSeconds === 'number'
    && Number.isInteger(value.expiresInSeconds)
    && value.expiresInSeconds > 0;
}

function readErrorMessage(value: unknown): string | undefined {
  if (!isRecord(value) || !isRecord(value.error) || typeof value.error.message !== 'string') return undefined;
  return value.error.message;
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null;
}
