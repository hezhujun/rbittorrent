export type ServiceSettings = {
  downloadDirectory: string;
  publicTrackers: string[];
  maxWorkingTrackers: number;
  autoResumeInterrupted: boolean;
};

export type TrafficTotals = { downloadedBytes: number; uploadedBytes: number };

export function isServiceSettings(value: unknown, requireDirectory = false): value is ServiceSettings {
  return isRecord(value) && typeof value.downloadDirectory === 'string'
    && (!requireDirectory || value.downloadDirectory.length > 0)
    && Array.isArray(value.publicTrackers) && value.publicTrackers.every(item => typeof item === 'string')
    && typeof value.autoResumeInterrupted === 'boolean'
    && typeof value.maxWorkingTrackers === 'number' && Number.isInteger(value.maxWorkingTrackers) && value.maxWorkingTrackers > 0;
}

export function isTrafficTotals(value: unknown): value is TrafficTotals {
  return isRecord(value) && ['downloadedBytes', 'uploadedBytes'].every(key =>
    typeof value[key] === 'number' && Number.isFinite(value[key]) && value[key] >= 0);
}

export function isHealthResponse(value: unknown): value is { status: 'ok' } {
  return isRecord(value) && value.status === 'ok';
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null;
}
