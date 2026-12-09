import { createLogCallback } from "@submitqueue/web-platform/logging";
import { safeInt64ToNumber } from "../core/int64.js";
import type { RequestDependenciesModel, RequestDependencyModel, RequestSummaryModel } from "../entity/index.js";
import { callGateway } from "./gateway-call.js";
import type { PageDependencies } from "./page.js";

const MAX_DEPENDENCY_LINKS = 20;
const MAX_REFERENCE_LENGTH = 255;
const MAX_OBSERVATION_AGE_MS = 30_000;
const batchStates = new Set(["created", "speculating", "landing", "cancelling"]);

/** Loads optional evidence without allowing its failure or visibility to break the request page. */
export async function loadRequestDependencies(deps: PageDependencies, request: RequestSummaryModel): Promise<RequestDependenciesModel> {
  const unavailable = { state: "unavailable" } as const;
  const read = deps.gateway.getRequestDependencies?.bind(deps.gateway);
  if (!read || request.status !== "speculating") {
    return unavailable;
  }
  const input = { queue: request.queue, sqid: request.sqid };
  try {
    const response = await callGateway(deps.gatewayOptions, "dependencies", input, () => read(input));
    if (!response.ok) {
      return unavailable;
    }
    const value = response.value;
    const now = deps.now();
    const observedAtMs = safeInt64ToNumber(value.observedAtMs);
    if (value.queue !== input.queue || value.sqid !== input.sqid || observedAtMs === null || observedAtMs <= 0 ||
      observedAtMs > now || now - observedAtMs > MAX_OBSERVATION_AGE_MS || !Array.isArray(value.dependencies)) {
      return unavailable;
    }
    if (value.state === "not_reported") {
      return value.pathId === "" && value.dependencies.length === 0 ? { state: "not_reported", observedAtMs } : unavailable;
    }
    if (value.state !== "waiting" || typeof value.pathId !== "string" || value.pathId === "" || value.pathId.length > MAX_REFERENCE_LENGTH ||
      typeof value.batchId !== "string" || value.batchId === "" || value.batchId.length > MAX_REFERENCE_LENGTH ||
      value.dependencies.length === 0 || value.dependencies.length > MAX_DEPENDENCY_LINKS) {
      return unavailable;
    }
    const parentBatch = request.metadata.batch_id;
    if (parentBatch !== undefined && parentBatch !== value.batchId) {
      return unavailable;
    }
    const seen = new Set<string>();
    const dependencies: RequestDependencyModel[] = [];
    for (const dependency of value.dependencies) {
      if (typeof dependency.sqid !== "string" || dependency.sqid === "" || dependency.sqid.length > MAX_REFERENCE_LENGTH ||
        dependency.sqid === request.sqid || seen.has(dependency.sqid) || typeof dependency.batchId !== "string" ||
        dependency.batchId === "" || dependency.batchId.length > MAX_REFERENCE_LENGTH || dependency.batchId === value.batchId || !batchStates.has(dependency.batchState)) {
        return unavailable;
      }
      seen.add(dependency.sqid);
      dependencies.push({
        sqid: dependency.sqid, batchId: dependency.batchId, batchState: dependency.batchState as RequestDependencyModel["batchState"],
      });
    }
    // Validate the whole group before invoking host authorization on any reference.
    for (const dependency of dependencies) {
      if ((await deps.canReadRequest(request.queue, dependency.sqid)) !== true) {
        return unavailable;
      }
    }
    return { state: "waiting", observedAtMs, pathId: value.pathId, dependencies };
  } catch {
    createLogCallback(deps.gatewayOptions.onLog)("warn", "SubmitQueue dependency evidence could not be verified", { operation: "dependencies", ...input });
    return unavailable;
  }
}
