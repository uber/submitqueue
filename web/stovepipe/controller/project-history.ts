import type { StovepipeService } from "../extension/service/index.js";
import type { StovepipePaths } from "../core/paths.js";
import type { ProjectHistoryModel } from "../entity/index.js";

export async function loadProjectHistory(
  service: StovepipeService,
  paths: StovepipePaths,
  queue: string,
  project: string,
  pageToken: string,
  signal?: AbortSignal,
): Promise<ProjectHistoryModel> {
  const result = await service.listProjectHistory(
    { queue, project, pageSize: 50, pageToken },
    signal ? { signal } : {},
  );
  return {
    project,
    entries: result.entries.map(entry => ({
      project: entry.project,
      historyHref: paths.projectHistory(queue, entry.project),
      requestId: entry.requestId.toString(),
      requestHref: paths.request(queue, entry.requestId),
      degree: entry.degree,
      timestampMs: entry.timestampMs.toString(),
      stateSource: entry.stateSource,
    })),
    firstHref: pageToken ? paths.projectHistory(queue, project) : null,
    nextHref: result.nextPageToken ? paths.projectHistory(queue, project, result.nextPageToken) : null,
  };
}
