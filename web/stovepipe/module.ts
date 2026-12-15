import { createLogCallback, type LogCallback } from "@submitqueue/web-platform/logging";
import { parseStovepipeRoute } from "./core/route.js";
import type { StovepipeService } from "./extension/service/index.js";
import type { Queue, ReadResult, StovepipePageModel } from "./entity/index.js";
import { parseProjectPageSize, StovepipePaths } from "./core/paths.js";
import { selectIssueProjects, selectProjectIssues, type RequestSections } from "./core/request-sections.js";
import { readSection } from "./controller/page.js";
import { loadQueueRequests } from "./controller/queue.js";
import { loadOpenIssues, loadRequestIssues, loadIssueProjects, loadIssueHistory } from "./controller/issues.js";
import { loadRequestHistory, type BuildUrlResolver } from "./controller/request.js";
import { loadProjectStatus, loadProjectIssues } from "./controller/projects.js";
import { loadProjectHistory } from "./controller/project-history.js";
import { loadProjects } from "./controller/tracked-projects.js";
import { loadBrokenProjects } from "./controller/broken-projects.js";
import { loadFixAttempts } from "./controller/fix-attempts.js";

export interface StovepipeWebRequest {
  /** Percent-encoded URL pathname, including the mount path. */
  path: string;
  search: URLSearchParams;
  principal?: unknown;
  signal?: AbortSignal;
  /** Correlation ID for logs; generated when absent. */
  requestId?: string;
  /** Host callback bound to this request's logging context; absent means silent. */
  onLog?: LogCallback;
}
export type StovepipeWebResult =
  | { kind: "render"; model: StovepipePageModel }
  | { kind: "not-found" }
  | { kind: "forbidden" }
  | { kind: "redirect"; href: string };
export interface StovepipeWebOptions {
  service: StovepipeService | ((request: StovepipeWebRequest) => StovepipeService);
  queues: readonly Queue[];
  paths?: StovepipePaths;
  authorize?(principal: unknown, queue: string): boolean | Promise<boolean>;
  /** Maps opaque build IDs to absolute HTTP(S) URLs; undefined leaves the ID as text. */
  resolveBuildUrl?: BuildUrlResolver;
}
export function createStovepipeWeb(options: StovepipeWebOptions) {
  const paths = options.paths ?? new StovepipePaths();
  async function resolveRoute(request: StovepipeWebRequest) {
    const route = parseStovepipeRoute(request.path, paths, options.queues);
    if (!route) return { kind: "not-found" } as const;
    if (options.authorize && !(await options.authorize(request.principal, route.queue.name)))
      return { kind: "forbidden" } as const;
    const service = typeof options.service === "function" ? options.service(request) : options.service;
    return { kind: "route", ...route, service } as const;
  }

  function sectionReaders(service: StovepipeService, queue: string, requestId: string, request: StovepipeWebRequest, onLog: LogCallback) {
    const search = request.search;
    const issuesPage = search.get("issues") ?? "";
    const projectsPage = search.get("projects") ?? "";
    const projectPageSize = parseProjectPageSize(search.get("projectPageSize"));
    const issue = selectIssueProjects(search);
    const project = selectProjectIssues(search);
    return {
      "project-results": () => readSection(() => loadProjectStatus(service, paths, queue, requestId,
        projectsPage, projectPageSize, request.signal), onLog, "project results"),
      "request-issues": () => readSection(() => loadRequestIssues(service, paths, queue, requestId, issuesPage, request.signal), onLog, "request issues"),
      "fix-attempts": () => readSection(() => loadFixAttempts(service, queue, requestId, search.get("fixes") ?? "", request.signal), onLog, "fix attempts"),
      "issue-projects": issue ? () => readSection(() => loadIssueProjects(service, paths, queue, requestId, issue.taskId, issue.unitId,
        issuesPage, issue.cursor, request.signal), onLog, "affected projects") : null,
      "project-issues": project ? () => readSection(() => loadProjectIssues(service, paths, queue, requestId, project.project,
        projectsPage, projectPageSize, project.cursor, request.signal), onLog, "project issues") : null,
    };
  }

  function requestLogger(request: StovepipeWebRequest) {
    return createLogCallback(request.onLog, { requestId: request.requestId ?? globalThis.crypto.randomUUID(), path: request.path });
  }
  return {
    async readRequestSection(request: StovepipeWebRequest, section: string): Promise<
      { kind: "not-found" | "forbidden" | "invalid" } | { kind: "section"; result: ReadResult<RequestSections[keyof RequestSections]> }
    > {
      if (section !== "project-results" && section !== "request-issues" && section !== "fix-attempts" && section !== "issue-projects" && section !== "project-issues")
        return { kind: "invalid" };
      const route = await resolveRoute(request);
      if (route.kind !== "route") return route;
      if (!route.requestId) return { kind: "not-found" };
      const read = sectionReaders(route.service, route.queue.name, route.requestId, request, requestLogger(request))[section];
      return read ? { kind: "section", result: await read() } : { kind: "invalid" };
    },
    async handle(request: StovepipeWebRequest): Promise<StovepipeWebResult> {
      const onLog = requestLogger(request);
      try {
        if (request.path === (paths.basePath || "/")) {
          const first = options.queues[0];
          return first
            ? { kind: "redirect", href: paths.queue(first.name) }
            : { kind: "not-found" };
        }
        const route = await resolveRoute(request);
        if (route.kind !== "route") return route;
        const { queue, requestId, service } = route;
        const projectsView = !requestId && request.search.get("view") === "projects";
        const issuesView = !requestId && request.search.get("view") === "issues";
        const brokenProjectsView = !requestId && request.search.get("view") === "broken-projects";
        const projectHistoryView = !requestId && request.search.get("view") === "project-history";
        const historyProject = request.search.get("project") ?? "";
        const issueHistoryView = !requestId && request.search.get("view") === "issue-history";
        const historyTask = request.search.get("task") ?? "";
        const historyUnit = request.search.get("unit") ?? "";
        if (issueHistoryView && !historyTask && historyUnit) return { kind: "not-found" };
        function queueViewHref(name: string) {
          if (projectsView) return paths.projects(name);
          if (issuesView) return paths.openIssues(name);
          if (brokenProjectsView) return paths.brokenProjects(name);
          if (projectHistoryView && !historyProject) return paths.projectHistory(name);
          if (issueHistoryView && !historyTask) return paths.issueHistory(name);
          return paths.queue(name);
        }
        const common = {
          key: `${request.path}?${request.search}`,
          queue: queue.name,
          queues: options.queues.map((queue) => ({
            name: queue.name,
            href: queueViewHref(queue.name),
          })),
          queueHref: paths.queue(queue.name),
          latestHref: queueViewHref(queue.name),
          showLatestLink: Boolean(!requestId && (!issueHistoryView || !historyTask) && (!projectHistoryView || !historyProject) && request.search.get("page")),
          loadedAtMs: Date.now(),
        };

        if (projectsView) {
          const projects = await readSection(
            () => loadProjects(service, paths, queue.name, request.search.get("page") ?? "", request.signal),
            onLog,
            "tracked projects",
          );
          return { kind: "render", model: { ...common, kind: "projects", projects } };
        }
        if (projectHistoryView) {
          const projectHistory = await readSection(
            () => loadProjectHistory(service, paths, queue.name, historyProject, request.search.get("page") ?? "", request.signal),
            onLog,
            "project history",
          );
          return { kind: "render", model: { ...common, kind: historyProject ? "project-history" : "queue-project-history", projectHistory } };
        }

        if (issueHistoryView) {
          const issueHistory = await readSection(
            () => loadIssueHistory(
              service, paths, queue.name, historyTask, historyUnit,
              request.search.get("page") ?? "", request.signal,
            ),
            onLog,
            "issue history",
          );

          return {
            kind: "render",
            model: { ...common, kind: historyTask ? "issue-history" : "queue-issue-history", issueHistory },
          };
        }

        if (brokenProjectsView) {
          const brokenProjects = await readSection(
            () => loadBrokenProjects(service, paths, queue.name, request.search.get("page") ?? "", request.signal),
            onLog,
            "broken projects",
          );
          return { kind: "render", model: { ...common, kind: "broken-projects", brokenProjects } };
        }
        if (issuesView) {
          const issues = await readSection(
            () => loadOpenIssues(service, paths, queue.name, request.search.get("page") ?? "", request.signal),
            onLog,
            "open issues",
          );
          return { kind: "render", model: { ...common, kind: "issues", issues } };
        }
        if (!requestId) {
          const requests = await readSection(
            () =>
              loadQueueRequests(
                service,
                paths,
                queue.name,
                request.search.get("page") ?? "",
                request.signal
              ),
            onLog,
            "queue requests"
          );
          return { kind: "render", model: { ...common, kind: "queue", requests } };
        }
        const requestIssuesView = request.search.get("view") === "issues";
        const issuesPage = request.search.get("issues") ?? "";
        const issue = requestIssuesView ? selectIssueProjects(request.search) : null;
        const projectsCursor = request.search.get("projects") ?? "";
        const projectPageSize = parseProjectPageSize(request.search.get("projectPageSize"));
        const projectResultsView = !["issues", "history", "fix-attempts"].includes(request.search.get("view") ?? "");
        const project = projectResultsView ? selectProjectIssues(request.search) : null;
        const readers = sectionReaders(service, queue.name, requestId, request, onLog);
        const [history, projectStatus, requestIssues, fixAttempts, issueProjectsResult, projectIssuesResult] = await Promise.all([
          readSection(
            () => loadRequestHistory(service, paths, queue.name, requestId, options.resolveBuildUrl, request.signal),
            onLog,
            "request history",
          ),
          readers["project-results"](),
          requestIssuesView ? readers["request-issues"]() : null,
          request.search.get("view") === "fix-attempts" ? readers["fix-attempts"]() : null,
          issue ? readers["issue-projects"]?.() : null,
          project ? readers["project-issues"]?.() : null,
        ]);
        const issueProjects = issue && issueProjectsResult ? {
          taskId: issue.taskId, unitId: issue.unitId, key: issue.key,
          closeHref: paths.requestIssues(queue.name, requestId, issuesPage), result: issueProjectsResult,
        } : null;
        const projectIssues = project && projectIssuesResult ? {
          project: project.project, key: project.key,
          closeHref: paths.request(queue.name, requestId, projectsCursor, projectPageSize), result: projectIssuesResult,
        } : null;
        return {
          kind: "render",
          model: { ...common, kind: "request", requestId, history, projectStatus, requestIssues, fixAttempts, issueProjects, projectIssues },
        };
      } catch (error) {
        onLog("error", "Web page load failed", { error });
        throw error;
      }
    },
  };
}
