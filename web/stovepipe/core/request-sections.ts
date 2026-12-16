import type { FixAttemptsModel, IssueProjectsModel, ProjectIssuesModel, ProjectStatusModel, RequestIssuesModel } from "../entity/index.js";

export interface RequestSections {
  /** Recorded project results on the selected page. */
  "project-results": ProjectStatusModel;
  /** Recorded issues for the selected request. */
  "request-issues": RequestIssuesModel;
  /** Retained fix milestones for the selected request. */
  "fix-attempts": FixAttemptsModel;
  /** Projects attributed to the selected issue. */
  "issue-projects": IssueProjectsModel;
  /** Issues attributed to the selected project. */
  "project-issues": ProjectIssuesModel;
}

export const issueProjectFields = ["issueTask", "issueUnit", "affectedProjects"] as const;
export const projectPageFields = ["projects", "projectPageSize"] as const;
export const projectIssueFields = ["project", "projectIssues"] as const;

export function selectIssueProjects(search: URLSearchParams) {
  const taskId = search.get("issueTask") ?? "";
  const unitId = search.get("issueUnit") ?? "";
  const cursor = search.get("affectedProjects") ?? "";
  return taskId && unitId ? { taskId, unitId, cursor, key: JSON.stringify([taskId, unitId, cursor]) } : null;
}

export function selectProjectIssues(search: URLSearchParams) {
  const project = search.get("project") ?? "";
  const cursor = search.get("projectIssues") ?? "";
  return project ? { project, cursor, key: JSON.stringify([project, cursor]) } : null;
}
