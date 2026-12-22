import type { BrokenProjectsModel } from "../entity/index.js";
import type { StovepipeService } from "../extension/service/index.js";
import type { StovepipePaths } from "../core/paths.js";

export async function loadBrokenProjects(
  service: StovepipeService,
  paths: StovepipePaths,
  queue: string,
  pageToken: string,
  signal?: AbortSignal,
): Promise<BrokenProjectsModel> {
  const result = await service.listBrokenProjects(
    { queue, pageSize: 50, pageToken },
    signal ? { signal } : {},
  );
  return {
    projects: result.projects.map(project => ({
      project: project.project,
      historyHref: paths.projectHistory(queue, project.project),
      brokenSinceMs: project.brokenSinceMs.toString(),
      firstBrokenRequestId: project.firstBrokenRequestId.toString(),
      firstBrokenRequestHref: paths.request(queue, project.firstBrokenRequestId),
      requestId: project.requestId.toString(),
      requestHref: paths.request(queue, project.requestId),
    })),
    firstHref: pageToken ? paths.brokenProjects(queue) : null,
    nextHref: result.nextPageToken ? paths.brokenProjects(queue, result.nextPageToken) : null,
  };
}
