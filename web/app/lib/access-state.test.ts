import { expect, it } from 'vitest';
import { accessState } from './access-state';
import { fetchAuthStatus } from './auth';
it('does not open the console when the initial backend check fails', () => {
  expect(accessState('checking', { type: 'unavailable' })).toBe('unavailable');
  expect(accessState('locked', { type: 'unavailable' })).toBe('unavailable');
  expect(accessState('unavailable', { type: 'retry' })).toBe('checking');
});
it('recovers according to authentication and preserves mounted state during an outage', () => {
  expect(accessState('unavailable', { type: 'available', enabled: true, hasToken: false })).toBe('locked');
  expect(accessState('unavailable', { type: 'available', enabled: true, hasToken: true })).toBe('open');
  expect(accessState('unavailable', { type: 'available', enabled: false, hasToken: false })).toBe('open');
  expect(accessState('open', { type: 'unavailable' })).toBe('open');
  expect(accessState('open', { type: 'retry' })).toBe('open');
  expect(accessState('open', { type: 'unauthorized' })).toBe('locked');
});
it('rejects unreachable or malformed auth responses instead of treating them as disabled auth', async () => {
  await expect(fetchAuthStatus(async () => new Response('Service unavailable', { status: 502 }))).rejects.toThrow();
  await expect(fetchAuthStatus(async () => Response.json({}))).rejects.toThrow('Invalid auth status');
  const controller = new AbortController();
  controller.abort();
  await expect(fetchAuthStatus(async (_, init) => { init?.signal?.throwIfAborted(); return Response.json({ enabled: false }); }, controller.signal)).rejects.toThrow();
});
