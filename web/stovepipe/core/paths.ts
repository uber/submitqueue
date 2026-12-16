import { formatRequestID } from "./route.js";
import { encodePathSegment } from "@submitqueue/web-platform/path-segment";

export const projectPageSizes = [25, 50, 100, 200] as const;

export function parseProjectPageSize(value: string | null): number {
  return projectPageSizes.find(size => String(size) === value) ?? 50;
}

export class StovepipePaths {
  readonly basePath: string;
  constructor(basePath = "") {
    this.basePath = basePath.replace(/\/$/u, "");
  }
  queue(queue: string, page = ""): string {
    const path = `${this.basePath}/${encodePathSegment(queue)}`;
    return page ? `${path}?${new URLSearchParams({ page })}` : path;
  }
  openIssues(queue: string, page = ""): string {
    const search = new URLSearchParams({ view: "issues" });
    if (page) search.set("page", page);
    return `${this.queue(queue)}?${search}`;
  }
  projects(queue: string, page = ""): string {
    const search = new URLSearchParams({ view: "projects" });
    if (page) search.set("page", page);
    return `${this.queue(queue)}?${search}`;
  }
  brokenProjects(queue: string, page = ""): string {
    const search = new URLSearchParams({ view: "broken-projects" });
    if (page) search.set("page", page);
    return `${this.queue(queue)}?${search}`;
  }
  projectHistory(queue: string, project = "", page = ""): string {
    const search = new URLSearchParams({ view: "project-history" });
    if (project) search.set("project", project);
    if (page) search.set("page", page);
    return `${this.queue(queue)}?${search}`;
  }
  issueHistory(queue: string, taskId = "", unitId = "", page = ""): string {
    const search = new URLSearchParams({ view: "issue-history" });
    if (taskId || unitId) {
      search.set("task", taskId);
      search.set("unit", unitId);
    }
    if (page) search.set("page", page);
    return `${this.queue(queue)}?${search}`;
  }
  requestIssues(queue: string, requestId: string | bigint, page = ""): string {
    const search = new URLSearchParams({ view: "issues" });
    if (page) search.set("issues", page);
    return `${this.request(queue, requestId)}?${search}`;
  }
  issueProjects(queue: string, requestId: string | bigint, taskId: string, unitId: string, issues = "", page = ""): string {
    const search = new URLSearchParams({ view: "issues", issueTask: taskId, issueUnit: unitId });
    if (issues) search.set("issues", issues);
    if (page) search.set("affectedProjects", page);
    return `${this.request(queue, requestId)}?${search}`;
  }
  projectIssues(queue: string, requestId: string | bigint, project: string, projects = "", projectPageSize = 50, page = ""): string {
    const search = new URLSearchParams({ project });
    if (projects) search.set("projects", projects);
    if (projectPageSize !== 50) search.set("projectPageSize", String(projectPageSize));
    if (page) search.set("projectIssues", page);
    return `${this.request(queue, requestId)}?${search}`;
  }
  request(queue: string, requestId: string | bigint, projects = "", projectPageSize = 50): string {
    const segment = typeof requestId === "bigint" ? formatRequestID(requestId) : requestId;
    const path = `${this.queue(queue)}/request/${encodePathSegment(segment)}`;
    const search = new URLSearchParams();
    if (projects) search.set("projects", projects);
    if (projectPageSize !== 50) search.set("projectPageSize", String(projectPageSize));
    return search.size ? `${path}?${search}` : path;
  }
}
