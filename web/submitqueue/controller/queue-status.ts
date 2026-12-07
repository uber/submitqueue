import { safeInt64ToNumber } from "../core/int64.js";
import type { QueueStatusModel } from "../entity/index.js";
import type { GatewayQueueStatusReader } from "../extension/gateway/index.js";
import { callGateway, type GatewayLoadOptions } from "./gateway-call.js";

export async function loadQueueStatus(
  gateway: GatewayQueueStatusReader,
  queue: string,
  options: GatewayLoadOptions = {},
): Promise<QueueStatusModel> {
  const read = gateway.getQueueStatus;
  if (read === undefined) {
    return { kind: "unsupported", queue };
  }
  const call = await callGateway(options, "queue-status", { queue }, () => read.call(gateway, { queue }));
  if (!call.ok) {
    return { kind: call.error.kind === "unsupported" ? "unsupported" : "unavailable", queue };
  }
  const value = call.value;
  if (value === null || typeof value !== "object" || value.queue !== queue ||
    typeof value.rejectLands !== "boolean" || typeof value.freezeProcessing !== "boolean" ||
    (value.reason !== undefined && typeof value.reason !== "string")) {
    return { kind: "unavailable", queue };
  }
  let observedAtMs: number | null;
  try {
    observedAtMs = safeInt64ToNumber(value.observedAtMs);
  } catch {
    return { kind: "unavailable", queue };
  }
  if (observedAtMs === null || observedAtMs <= 0) {
    return { kind: "unavailable", queue };
  }
  return { kind: "observed", queue, rejectLands: value.rejectLands, freezeProcessing: value.freezeProcessing, observedAtMs, reason: value.reason ?? "" };
}
