import { createLogCallback } from "@submitqueue/web-platform/logging";
import { canRequestCancellation } from "../core/cancellation.js";
import type { RequestCancellationInput, RequestCancellationResult } from "../entity/cancellation.js";
import type { GatewayCanceller, GatewayQueueReader, GatewayReader } from "../extension/gateway/index.js";
import { callGateway, type GatewayLoadOptions } from "./gateway-call.js";

/**
 * Requests best-effort cancellation through a host's server-side gateway.
 * The host must authenticate, authorize and protect the mutation against CSRF
 * before calling this function. A rejected Cancel may already have recorded intent.
 */
export async function requestCancellation(
  gateway: GatewayReader & GatewayQueueReader & GatewayCanceller,
  input: RequestCancellationInput,
  options: GatewayLoadOptions = {},
): Promise<RequestCancellationResult> {
  if (typeof input.queue !== "string" || typeof input.sqid !== "string" ||
    input.queue === "" || input.sqid === "" ||
    new TextEncoder().encode(input.queue).length > 235 || new TextEncoder().encode(input.sqid).length > 255) {
    return { kind: "invalid" };
  }
  const catalog = await callGateway(options, "queues", input, () => gateway.listQueues({}));
  if (!catalog.ok) return { kind: "unavailable" };
  if (!catalog.value.queues.some(queue => queue.name === input.queue)) return { kind: "not-found" };
  const summary = await callGateway(options, "summary", input, () => gateway.getRequestSummaryByID(input));
  if (!summary.ok) return { kind: summary.error.kind === "not-found" ? "not-found" : "unavailable" };
  const request = summary.value.request;
  if (!request || request.queue !== input.queue || request.sqid !== input.sqid) return { kind: "unavailable" };
  if (!canRequestCancellation(request.status)) return { kind: "not-active" };

  // Do not retry here: the gateway persists intent before publishing the message.
  const cancellation = await callGateway(options, "cancel", input, () => gateway.cancel({ ...input, reason: "" }));
  const result: RequestCancellationResult = { kind: cancellation.ok ? "requested" : "unconfirmed" };
  createLogCallback(options.onLog)("info", "SubmitQueue cancellation request completed", { ...input, outcome: result.kind });
  return result;
}
