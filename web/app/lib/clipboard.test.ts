import { describe, expect, it, vi } from 'vitest';
import { copyText } from './clipboard';

describe('copyText', () => {
  it('passes the exact text to the modern clipboard writer', async () => {
    const modern = vi.fn(async () => undefined);
    const legacy = vi.fn(() => true);
    await copyText('magnet:?xt=urn:btih:abc', modern, legacy);
    expect(modern).toHaveBeenCalledWith('magnet:?xt=urn:btih:abc');
    expect(legacy).not.toHaveBeenCalled();
  });

  it('uses the legacy writer when the modern API is unavailable or rejected', async () => {
    const legacy = vi.fn(() => true);
    await copyText('first', undefined, legacy);
    await copyText('second', vi.fn(async () => { throw new Error('insecure context'); }), legacy);
    expect(legacy).toHaveBeenNthCalledWith(1, 'first');
    expect(legacy).toHaveBeenNthCalledWith(2, 'second');
  });

  it('reports failure when neither clipboard path succeeds', async () => {
    await expect(copyText('magnet', undefined, () => false)).rejects.toThrow('Clipboard write failed');
  });
});
