import type { RequestSummaryModel } from "../entity/index.js";
import type { RequestSummary } from "../extension/service/index.js";
import type { StovepipePaths } from "../core/paths.js";

export function httpLink(href: string | undefined): { href?: string } {
  if (!href || !URL.canParse(href)) return {};
  const { protocol } = new URL(href);
  return protocol === "https:" || protocol === "http:" ? { href } : {};
}

export function mapRequestSummary(
  request: RequestSummary,
  paths: StovepipePaths,
): RequestSummaryModel {
  return {
    id: request.requestId.toString(),
    href: paths.request(request.queue, request.requestId),
    changeUri: request.changeUri,
    baseUri: request.baseUri,
    state: request.requestState,
    updatedAtMs: request.stateUpdatedAtMs.toString(),
    acceptedAtMs: request.acceptedAtMs.toString(),
    outcomeReason: request.outcomeReason,
    projectCount: request.projectCount,
    brokenProjectCount: request.brokenProjectCount,
    projectAnalysisDecision: request.projectAnalysisDecision,
  };
}
