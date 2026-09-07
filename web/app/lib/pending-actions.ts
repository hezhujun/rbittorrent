export function updatePendingActionCount(current: number, pending: boolean): number {
  return pending ? current + 1 : Math.max(0, current - 1);
}
