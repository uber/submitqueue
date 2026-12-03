import type { RequestSummaryModel } from "../entity/index.js";
import { isTerminalStatus } from "./status.js";

/** Compact duration such as `45s`, `3m 05s`, `2h 10m`, or `4d 3h`; negative spans read as zero. */
export function formatElapsed(ms: number): string {
  const seconds = Math.max(0, Math.floor(ms / 1_000));
  const [days, hours, minutes] = [Math.floor(seconds / 86_400), Math.floor(seconds / 3_600) % 24, Math.floor(seconds / 60) % 60];
  if (days > 0) return `${days}d ${hours}h`;
  if (hours > 0) return `${hours}h ${minutes}m`;
  if (minutes > 0) return `${minutes}m ${String(seconds % 60).padStart(2, "0")}s`;
  return `${seconds}s`;
}

/** `ms` rounded down to the finest unit `formatElapsed` shows for it, so equal displays compare equal. */
export function quantizeElapsed(ms: number): number {
  const unitMs = ms < 3_600_000 ? 1_000 : ms < 86_400_000 ? 60_000 : 3_600_000;
  return Math.floor(Math.max(0, ms) / unitMs) * unitMs;
}

/**
 * Time from receipt to the terminal status for a finished request, or to `nowMs` for one still in flight.
 * Null when a finished request does not report when its status was recorded. Never negative, because the
 * gateway and the viewer's clock can disagree.
 */
export function requestDurationMs(request: RequestSummaryModel, nowMs: number): number | null {
  if (!isTerminalStatus(request.status)) {
    return Math.max(0, nowMs - request.receivedAtMs);
  }
  return request.updatedAtMs === null ? null : Math.max(0, request.updatedAtMs - request.receivedAtMs);
}
