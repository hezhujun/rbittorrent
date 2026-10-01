import { afterEach, describe, expect, it, vi } from 'vitest';
import { isStartupStatus } from './contracts/startup';
import { fetchStartup, hasRecoveryTasks, initialStartupState, startupBlocksMutations, taskRecovery, watchStartup, type StartupState, type StartupStatus } from './startup';
import { countTorrentsByFilter } from './torrents';

const recovering: StartupStatus = { phase: 'recovering', total: 3, completed: 1, failed: 0, currentTaskId: 'current', queuedTaskIds: ['queued'] };
const ready: StartupStatus = { ...recovering, phase: 'ready', completed: 3, failed: 1, currentTaskId: null, queuedTaskIds: [] };
afterEach(() => vi.useRealTimers());

describe('startup contract and access', () => {
  it('accepts required nullable ids and counts processed cancellations and failures', () => {
    expect(isStartupStatus(recovering)).toBe(true);
    expect(isStartupStatus(ready)).toBe(true);
    expect(isStartupStatus({ ...ready, phase: 'stopping' })).toBe(true);
  });
  it.each([
    { phase: 'unknown' }, { total: -1 }, { completed: 4 }, { failed: 2 },
    { completed: 0.5 }, { currentTaskId: undefined }, { queuedTaskIds: ['queued', 'queued'] },
    { queuedTaskIds: ['current'] }, { queuedTaskIds: [1] }, { phase: 'ready' },
  ])('rejects invalid shape or progress %j', patch => {
    expect(isStartupStatus({ ...recovering, ...patch })).toBe(false);
  });
  it('only releases conflicting mutations for known ready or explicit legacy 404', () => {
    expect(startupBlocksMutations(initialStartupState)).toBe(true);
    expect(startupBlocksMutations({ snapshot: recovering, unavailable: false })).toBe(true);
    expect(startupBlocksMutations({ snapshot: { ...ready, phase: 'stopping' }, unavailable: false })).toBe(true);
    expect(startupBlocksMutations({ snapshot: ready, unavailable: true })).toBe(true);
    expect(startupBlocksMutations({ snapshot: ready, unavailable: false })).toBe(false);
    expect(startupBlocksMutations({ snapshot: null, unavailable: false })).toBe(false);
  });
  it('offers recovery Stop identities without changing canonical task filters', () => {
    const state = { snapshot: recovering, unavailable: false };
    expect(taskRecovery(state, 'current')).toBe('current');
    expect(taskRecovery(state, 'queued')).toBe('queued');
    expect(taskRecovery(state, 'other')).toBeUndefined();
    expect(hasRecoveryTasks(state)).toBe(true);
    expect(hasRecoveryTasks({ snapshot: ready, unavailable: false })).toBe(false);
    expect(taskRecovery({ snapshot: ready, unavailable: false }, 'queued')).toBeUndefined();
    expect(countTorrentsByFilter([{ id: 'queued', name: 'queued', status: 'stopped', totalBytes: 0, downloadedBytes: 0, uploadedBytes: 0, leftBytes: 0, downloadBytesPerSecond: 0, uploadBytesPerSecond: 0, verifiedPieces: 0, selectedPieces: 0, connectedPeers: 0 }]).stopped).toBe(1);
  });
  it('treats only 404 as legacy; invalid payload and access failures remain errors', async () => {
    await expect(fetchStartup(async () => new Response(null, { status: 404 }))).resolves.toBeNull();
    await expect(fetchStartup(async () => Response.json(recovering))).resolves.toEqual(recovering);
    await expect(fetchStartup(async () => Response.json({ status: 'ok' }))).rejects.toThrow('Invalid startup');
    for (const status of [401, 403, 500, 503]) {
      await expect(fetchStartup(async () => new Response(null, { status }))).rejects.toThrow(String(status));
    }
  });
});

describe('startup polling lifetime', () => {
  it('serializes slow requests and keeps recovery snapshot on error without inventing offline', async () => {
    vi.useFakeTimers();
    let resolve!: (response: Response) => void;
    const pending = new Promise<Response>(done => { resolve = done; });
    const fetcher = vi.fn().mockReturnValueOnce(pending).mockRejectedValueOnce(new Error('unavailable')).mockResolvedValue(Response.json(ready));
    const receive = vi.fn<(state: StartupState) => void>();
    const cancel = watchStartup(receive, fetcher);
    await vi.advanceTimersByTimeAsync(3000);
    expect(fetcher).toHaveBeenCalledTimes(1);
    resolve(Response.json(recovering));
    await vi.advanceTimersByTimeAsync(0);
    expect(receive).toHaveBeenLastCalledWith({ snapshot: recovering, unavailable: false });
    await vi.advanceTimersByTimeAsync(1000);
    expect(receive).toHaveBeenLastCalledWith({ snapshot: recovering, unavailable: true });
    await vi.advanceTimersByTimeAsync(1000);
    expect(receive).toHaveBeenLastCalledWith({ snapshot: ready, unavailable: false });
    cancel();
  });
  it('aborts replacement backend requests and ignores late recovery responses', async () => {
    vi.useFakeTimers();
    let resolve!: (response: Response) => void;
    let signal: AbortSignal | undefined;
    const receive = vi.fn();
    const cancelOld = watchStartup(receive, (_input, init) => {
      signal = init?.signal as AbortSignal;
      return new Promise<Response>(done => { resolve = done; });
    });
    cancelOld();
    expect(signal?.aborted).toBe(true);
    const cancelNew = watchStartup(receive, async () => Response.json(ready));
    await vi.advanceTimersByTimeAsync(0);
    resolve(Response.json(recovering));
    await vi.advanceTimersByTimeAsync(1000);
    expect(receive.mock.calls).toEqual([[{ snapshot: ready, unavailable: false }]]);
    cancelNew();
  });
  it('continues checking a legacy backend without blocking normal use', async () => {
    vi.useFakeTimers();
    const fetcher = vi.fn().mockImplementation(async () => new Response(null, { status: 404 }));
    const receive = vi.fn();
    const cancel = watchStartup(receive, fetcher);
    await vi.advanceTimersByTimeAsync(5000);
    expect(fetcher).toHaveBeenCalledTimes(2);
    expect(receive).toHaveBeenLastCalledWith({ snapshot: null, unavailable: false });
    cancel();
  });
});
