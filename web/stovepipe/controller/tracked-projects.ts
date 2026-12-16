import type { ProjectsModel } from "../entity/index.js";
import type { StovepipeService } from "../extension/service/index.js";
import type { StovepipePaths } from "../core/paths.js";

export async function loadProjects(
  service: StovepipeService,
  paths: StovepipePaths,
  queue: string,
  pageToken: string,
  signal?: AbortSignal,
): Promise<ProjectsModel> {
  const result = await service.listProjects({ queue, pageSize: 50, pageToken }, signal ? { signal } : {});
  return {
    projects: result.projects.map(project => ({
      project: project.project,
      degree: project.degree,
      historyHref: paths.projectHistory(queue, project.project),
      requestId: project.requestId.toString(),
      requestHref: paths.request(queue, project.requestId),
    })),
    firstHref: pageToken ? paths.projects(queue) : null,
    nextHref: result.nextPageToken ? paths.projects(queue, result.nextPageToken) : null,
  };
}
