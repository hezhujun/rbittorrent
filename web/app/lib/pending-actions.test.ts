import { describe, expect, it } from 'vitest';
import { updatePendingActionCount } from './pending-actions';

describe('updatePendingActionCount', () => {
  it('keeps overlapping actions locked until both finish', () => {
    let count = updatePendingActionCount(0, true);
    count = updatePendingActionCount(count, true);
    expect(count).toBe(2);

    count = updatePendingActionCount(count, false);
    expect(count).toBe(1);
    count = updatePendingActionCount(count, false);
    expect(count).toBe(0);
  });

  it('never decrements below zero', () => {
    expect(updatePendingActionCount(0, false)).toBe(0);
  });
});
