import { isAuthStatus, isSessionResponse, type AuthStatus } from './contracts/auth';
export type { AuthStatus } from './contracts/auth';
import { backendFetch, getActiveBackend } from './backends';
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

export function getAuthToken(backend = getActiveBackend()): string | undefined {
  if (typeof window === 'undefined') return undefined;
  const saved = window.localStorage.getItem(tokenKey(backend));
  if (saved === null) return undefined;
  try {
    const session: unknown = JSON.parse(saved);
    if (!isRecord(session) || typeof session.token !== 'string' || typeof session.expiresAt !== 'number' || session.expiresAt <= Date.now()) {
      clearAuthToken(backend);
      return undefined;
    }
    return session.token;
  } catch {
    clearAuthToken(backend);
    return undefined;
  }
}

export function setAuthToken(token: string, expiresInSeconds = sessionSeconds, backend = getActiveBackend()): void {
  const session: StoredSession = { token, expiresAt: Date.now() + expiresInSeconds * 1000 };
  window.localStorage.setItem(tokenKey(backend), JSON.stringify(session));
}

export function clearAuthToken(backend = getActiveBackend()): void {
  if (typeof window !== 'undefined') window.localStorage.removeItem(tokenKey(backend));
}

export async function apiFetch(input: RequestInfo | URL, init: RequestInit = {}): Promise<Response> {
  const headers = new Headers(init.headers);
  const backend = getActiveBackend();
  const token = getAuthToken(backend);
  if (token) headers.set('authorization', `Bearer ${token}`);
  const response = await backendFetch(input, { ...init, headers });
  if (response.status === 401) {
    // A cancelled or superseded session must not log out a newer session.
    if (!init.signal?.aborted && getAuthToken(backend) === token) {
      clearAuthToken(backend);
      if (getActiveBackend() === backend) window.dispatchEvent(new Event('rbittorrent:auth-required'));
    }
    throw new UnauthorizedError();
  }
  return response;
}

export async function fetchAuthStatus(fetcher: Fetcher = backendFetch, signal?: AbortSignal): Promise<AuthStatus> {
  const response = await fetcher('/api/v1/auth/status', { cache: 'no-store', signal: signal ? AbortSignal.any([signal, AbortSignal.timeout(8000)]) : AbortSignal.timeout(8000) });
  if (!response.ok) throw new Error(`Auth status request failed: ${response.status}`);
  const payload: unknown = await response.json();
  if (!isAuthStatus(payload)) {
    throw new Error('Invalid auth status response');
  }
  return { enabled: payload.enabled };
}

export async function login(password: string, fetcher: Fetcher = backendFetch): Promise<string> {
  const backend = getActiveBackend();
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
  setAuthToken(payload.token, payload.expiresInSeconds, backend);
  return payload.token;
}

export async function changePassword(
  currentPassword: string,
  newPassword: string,
  fetcher: Fetcher = apiFetch,
): Promise<void> {
  const backend = getActiveBackend();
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
  setAuthToken(payload.token, payload.expiresInSeconds, backend);
}

function readErrorMessage(value: unknown): string | undefined {
  if (!isRecord(value) || !isRecord(value.error) || typeof value.error.message !== 'string') return undefined;
  return value.error.message;
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null;
}
