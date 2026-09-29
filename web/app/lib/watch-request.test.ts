import { afterEach, expect, it, vi } from 'vitest';
import { watchRequest } from './watch-request';
import { torrentRefreshDelay } from './torrents';

afterEach(() => vi.useRealTimers());

function deferred<T>() {
  let resolve!: (value: T) => void;
  let reject!: (error: unknown) => void;
  const promise = new Promise<T>((done, failed) => { resolve = done; reject = failed; });
  return { promise, resolve, reject };
}

it('serializes requests and measures the interval from completion', async () => {
  vi.useFakeTimers();
  const first = deferred<number>();
  const load = vi.fn().mockReturnValueOnce(first.promise).mockResolvedValue(2);
  const receive = vi.fn();
  const stop = watchRequest(load, receive, vi.fn(), { successDelay: 1000 });
  expect(load).toHaveBeenCalledTimes(1);
  await vi.advanceTimersByTimeAsync(10_000);
  expect(load).toHaveBeenCalledTimes(1);
  first.resolve(1);
  await vi.advanceTimersByTimeAsync(999);
  expect(receive).toHaveBeenCalledWith(1);
  expect(load).toHaveBeenCalledTimes(1);
  await vi.advanceTimersByTimeAsync(1);
  expect(load).toHaveBeenCalledTimes(2);
  stop();
});

it.each(['resolve', 'reject'] as const)('suppresses late %s and cancels the active request', async result => {
  vi.useFakeTimers();
  const pending = deferred<number>();
  const load = vi.fn<(signal: AbortSignal) => Promise<number>>(() => pending.promise);
  const receive = vi.fn(); const failed = vi.fn();
  const stop = watchRequest(load, receive, failed, { successDelay: 1, failureDelay: 1 });
  stop();
  expect(load.mock.calls[0][0].aborted).toBe(true);
  if (result === 'resolve') pending.resolve(1);
  else pending.reject(new Error('late offline response'));
  await vi.advanceTimersByTimeAsync(100);
  expect(receive).not.toHaveBeenCalled();
  expect(failed).not.toHaveBeenCalled();
  expect(load).toHaveBeenCalledTimes(1);
});

it('keeps a replacement effect isolated when the old transport ignores cancellation', async () => {
  vi.useFakeTimers();
  const old = deferred<string>(); const receive = vi.fn();
  const stopOld = watchRequest(() => old.promise, receive, vi.fn());
  stopOld();
  const stopNew = watchRequest(async () => 'new backend', receive, vi.fn());
  await vi.advanceTimersByTimeAsync(0);
  old.resolve('old backend');
  await vi.advanceTimersByTimeAsync(0);
  expect(receive.mock.calls).toEqual([['new backend']]);
  stopNew();
});

it('cleans up before a delayed request and during its receive callback', async () => {
  vi.useFakeTimers();
  const load = vi.fn().mockResolvedValue(1);
  const cancelDelayed = watchRequest(load, vi.fn(), vi.fn(), { initialDelay: 1000 });
  cancelDelayed();
  const stop = watchRequest(load, () => stop(), vi.fn(), { initialDelay: 0, successDelay: 1 });
  await vi.advanceTimersByTimeAsync(5000);
  expect(load).toHaveBeenCalledTimes(1);
  expect(vi.getTimerCount()).toBe(0);
});

it('preserves the last snapshot after failure and stops when the policy becomes idle', async () => {
  vi.useFakeTimers();
  const error = new Error('offline');
  const load = vi.fn().mockResolvedValueOnce(1).mockRejectedValueOnce(error).mockResolvedValue(0);
  let snapshot: number | undefined; let unavailable = false;
  const stop = watchRequest<number>(load, value => { snapshot = value; unavailable = false; }, () => {
    unavailable = true;
  }, { successDelay: value => value === 0 ? null : 1000, failureDelay: 250 });
  await vi.advanceTimersByTimeAsync(1000);
  expect(snapshot).toBe(1); expect(unavailable).toBe(true);
  await vi.advanceTimersByTimeAsync(250);
  expect(snapshot).toBe(0); expect(unavailable).toBe(false);
  await vi.advanceTimersByTimeAsync(5000);
  expect(load).toHaveBeenCalledTimes(3);
  stop();
});

it('keeps polling while add is pending even when no task has appeared yet', async () => {
  vi.useFakeTimers();
  let pending = true;
  const load = vi.fn().mockResolvedValue([]);
  const stop = watchRequest(load, vi.fn(), vi.fn(), {
    successDelay: torrents => torrentRefreshDelay(torrents, pending), failureDelay: 250,
  });
  await vi.advanceTimersByTimeAsync(500);
  expect(load).toHaveBeenCalledTimes(3);
  pending = false;
  await vi.advanceTimersByTimeAsync(5000);
  expect(load).toHaveBeenCalledTimes(4);
  stop();
});
