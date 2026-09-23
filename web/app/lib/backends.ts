// Capture selection at page startup so other tabs cannot redirect in-flight writes.
let activeBackend = '';
export const backendHeader = 'x-rbittorrent-backend';
export function getActiveBackend(): string { return activeBackend; }
export function setActiveBackend(id: string): void { activeBackend = id; }
export function backendFetch(input: RequestInfo | URL, init: RequestInit = {}): Promise<Response> {
  const headers = new Headers(init.headers);
  if (activeBackend) headers.set(backendHeader, activeBackend);
  return fetch(input, { ...init, headers, credentials: 'omit' });
}

const selectionKey = 'rbittorrent.backend';
export function restoreBackendSelection(entries: { id: string }[]): string {
  const saved = window.localStorage.getItem(selectionKey)
    ?? window.sessionStorage.getItem(selectionKey);
  const id = entries.find((entry) => entry.id === saved)?.id ?? entries[0]?.id;
  if (!id) throw new Error('No backend services configured');
  saveBackendSelection(id);
  return id;
}
export function saveBackendSelection(id: string): void {
  window.localStorage.setItem(selectionKey, id);
  window.sessionStorage.removeItem(selectionKey);
}
