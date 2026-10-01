export type StartupStatus = {
  phase: 'recovering' | 'ready' | 'stopping';
  total: number;
  completed: number;
  failed: number;
  currentTaskId: string | null;
  queuedTaskIds: string[];
};

export function isStartupStatus(value: unknown): value is StartupStatus {
  if (typeof value !== 'object' || value === null) return false;
  const item = value as Record<string, unknown>;
  if (!['recovering', 'ready', 'stopping'].includes(item.phase as string)
    || !['total', 'completed', 'failed'].every(key => Number.isSafeInteger(item[key]) && (item[key] as number) >= 0)
    || !(item.currentTaskId === null || typeof item.currentTaskId === 'string' && item.currentTaskId.length > 0)
    || !Array.isArray(item.queuedTaskIds)
    || !item.queuedTaskIds.every(id => typeof id === 'string' && id.length > 0)) return false;
  return (item.failed as number) <= (item.completed as number)
    && (item.completed as number) <= (item.total as number)
    && new Set(item.queuedTaskIds).size === item.queuedTaskIds.length
    && !item.queuedTaskIds.includes(item.currentTaskId)
    && (item.phase !== 'ready' || item.currentTaskId === null && item.queuedTaskIds.length === 0);
}
