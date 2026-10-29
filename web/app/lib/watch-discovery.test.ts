import { afterEach, expect, it, vi } from 'vitest';
import { watchDiscovery } from './watch-discovery';
afterEach(() => vi.useRealTimers());
it('keeps a submitted search fixed instead of polling it', async () => {
  vi.useFakeTimers();
  const fetch = vi.fn().mockResolvedValue('matching result'); const receive = vi.fn();
  const stop = watchDiscovery(fetch, receive, vi.fn());
  await vi.advanceTimersByTimeAsync(30000);
  expect(fetch).toHaveBeenCalledTimes(1); expect(receive).toHaveBeenCalledWith('matching result'); stop();
});
it('aborts the old search and ignores its late success', async () => {
  vi.useFakeTimers();
  let finish!: (v: string) => void; let signal!: AbortSignal;
  const receive = vi.fn();
  const stop = watchDiscovery(s => { signal = s; return new Promise<string>(resolve => { finish = resolve; }); }, receive, vi.fn());
  await vi.advanceTimersByTimeAsync(0); stop(); finish('old unfiltered page');
  await vi.advanceTimersByTimeAsync(30000);
  expect(signal.aborted).toBe(true); expect(receive).not.toHaveBeenCalled();
});
it('reports search failures without endlessly retrying', async () => {
  vi.useFakeTimers(); const error = new Error('database is locked');
  const fetch = vi.fn().mockRejectedValue(error); const failed = vi.fn();
  const stop = watchDiscovery(fetch, vi.fn(), failed);
  await vi.advanceTimersByTimeAsync(30000);
  expect(failed).toHaveBeenCalledWith(error); expect(fetch).toHaveBeenCalledTimes(1); stop();
});
it('polls the unfiltered first page only after the previous read completes', async () => {
  vi.useFakeTimers(); let finish!: (v: number) => void;
  const fetch = vi.fn(() => new Promise<number>(resolve => { finish = resolve; }));
  const stop = watchDiscovery(fetch, vi.fn(), vi.fn(), { repeat: true });
  await vi.advanceTimersByTimeAsync(10000); expect(fetch).toHaveBeenCalledTimes(1);
  finish(1); await vi.advanceTimersByTimeAsync(29999); expect(fetch).toHaveBeenCalledTimes(1);
  await vi.advanceTimersByTimeAsync(1); expect(fetch).toHaveBeenCalledTimes(2); stop(); finish(2);
});
