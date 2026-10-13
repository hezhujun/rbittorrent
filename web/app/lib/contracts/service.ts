export type ServiceSettings = {
  downloadDirectory: string;
  publicTrackers: string[];
  maxWorkingTrackers: number;
  autoResumeInterrupted: boolean;
  uploadLimitBytes?: number;
  downloadLimitBytes?: number;
};

export type TrafficTotals = { downloadedBytes: number; uploadedBytes: number };

export function isServiceSettings(value: unknown, requireDirectory = false): value is ServiceSettings {
  return isRecord(value) && typeof value.downloadDirectory === 'string'
    && (!requireDirectory || value.downloadDirectory.length > 0)
    && Array.isArray(value.publicTrackers) && value.publicTrackers.every(item => typeof item === 'string')
    && ((value.uploadLimitBytes === undefined && value.downloadLimitBytes === undefined)
      || (isTransferRate(value.uploadLimitBytes) && isTransferRate(value.downloadLimitBytes)))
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

export const MAX_TRANSFER_RATE_BYTES = 1_073_741_824;
export type TransferLimits = { uploadLimitBytes: number; downloadLimitBytes: number };
export function isTransferRate(value: unknown): value is number {
  return typeof value === 'number' && Number.isSafeInteger(value) && value >= 0 && value <= MAX_TRANSFER_RATE_BYTES;
}
export function hasTransferLimits(settings: ServiceSettings): settings is ServiceSettings & TransferLimits {
  return isTransferRate(settings.uploadLimitBytes) && isTransferRate(settings.downloadLimitBytes);
}
