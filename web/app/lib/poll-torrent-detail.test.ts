import { afterEach, describe, expect, it, vi } from 'vitest';
import { pollTorrentDetail } from './poll-torrent-detail';

afterEach(() => vi.useRealTimers());
describe('detail polling', () => {
  it('waits for each request and ignores late responses after close', async () => {
    vi.useFakeTimers();
    let finish!: (value: number) => void;
    const fetch = vi.fn(() => new Promise<number>((resolve) => { finish = resolve; }));
    const receive = vi.fn();
    const stop = pollTorrentDetail(fetch, receive, vi.fn());
    await vi.advanceTimersByTimeAsync(1000);
    expect(fetch).toHaveBeenCalledTimes(1);
    await vi.advanceTimersByTimeAsync(5000);
    expect(fetch).toHaveBeenCalledTimes(1);
    stop(); finish(42);
    await vi.advanceTimersByTimeAsync(5000);
    expect(receive).not.toHaveBeenCalled();
    expect(fetch).toHaveBeenCalledTimes(1);
  });
  it('continues after a temporary failure and reports fresh results', async () => {
    vi.useFakeTimers();
    const fetch = vi.fn().mockRejectedValueOnce(new Error('offline')).mockResolvedValue(7);
    const receive = vi.fn(); const error = vi.fn();
    const stop = pollTorrentDetail(fetch, receive, error);
    await vi.advanceTimersByTimeAsync(2000);
    expect(error).toHaveBeenCalledTimes(1);
    expect(receive).toHaveBeenCalledWith(7);
    stop();
  });
});
