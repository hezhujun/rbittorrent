export type AuthStatus = {
  enabled: boolean;
};

export function isSessionResponse(value: unknown): value is { token: string; expiresInSeconds: number } {
  return isRecord(value)
    && typeof value.token === 'string'
    && value.token.length > 0
    && typeof value.expiresInSeconds === 'number'
    && Number.isInteger(value.expiresInSeconds)
    && value.expiresInSeconds > 0;
}

export function isAuthStatus(value: unknown): value is AuthStatus {
  return isRecord(value) && typeof value.enabled === 'boolean';
}

export type Backend = { id: string; name: string };
export function isBackend(value: unknown): value is Backend {
  return isRecord(value) && typeof value.id === 'string' && typeof value.name === 'string';
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null;
}
