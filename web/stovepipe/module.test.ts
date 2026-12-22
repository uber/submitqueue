import { describe, expect, it, vi } from "vitest";
import { createStovepipeWeb, type StovepipeWebOptions } from "./module.js";
import { StovepipePaths } from "./core/paths.js";
import { ProjectAnalysisDecision } from "./entity/index.js";
import type {
  StovepipeService,
  RequestSummary,
  ProjectStatus,
  HistoryEvent,
} from "./extension/service/index.js";

const summary: RequestSummary = {
  requestId: 9007199254740993n,
  queue: "repo/main",
  changeUri: "git://repo/main/sha?x=1&file=src%2Fmain#fragment",
  baseUri: "git://repo/main/base",
  requestState: "future_state",
  stateUpdatedAtMs: 9007199254740993n,
  acceptedAtMs: 100n,
  outcomeReason: "future_reason",
  projectCount: 51,
  brokenProjectCount: 2,
  projectAnalysisDecision: ProjectAnalysisDecision.UNKNOWN,
};
function createPageTestContext(options: Pick<StovepipeWebOptions, "resolveBuildUrl"> = {}) {
  const service: StovepipeService = {
    listProjects: vi.fn().mockResolvedValue({ projects: [], nextPageToken: "" }),
    listBrokenProjects: vi.fn().mockResolvedValue({ projects: [], nextPageToken: "" }),
    listProjectHistory: vi.fn().mockResolvedValue({ entries: [], nextPageToken: "" }),
    listIssueHistory: vi.fn().mockResolvedValue({ events: [], nextPageToken: "" }),
    listRequestIssuesByProject: vi.fn().mockResolvedValue({ attributions: [], attributionComplete: true, nextPageToken: "" }),
    listRequestProjectsByIssue: vi.fn().mockResolvedValue({ attributions: [], attributionComplete: true, nextPageToken: "" }),
    getIssuesByRequestID: vi.fn().mockResolvedValue({ issues: [], status: "complete", nextPageToken: "" }),
    listFixAttemptsByRequestID: vi.fn().mockResolvedValue({ fixAttempts: [], nextPageToken: "" }),
    listOpenIssues: vi.fn().mockResolvedValue({ issues: [], nextPageToken: "" }),
    list: vi
      .fn()
      .mockResolvedValue({ requests: [], nextPageToken: "older+/page" }),
    getRequestHistoryByID: vi.fn().mockResolvedValue({
      requestSummary: summary,
      events: [
        {
          eventId: "e1",
          timestampMs: 100n,
          occurrence: { case: "event", value: "future_event" },
          outcomeReason: "event_reason",
        },
      ],
    }),
    getProjectStatusByID: vi.fn().mockResolvedValue({
      queue: summary.queue,
      requestId: summary.requestId,
      requestState: "processing",
      updatedAtMs: 9007199254740993n,
      repositoryResult: { case: "repositoryBreakageDegree", value: 0 },
      projectResultsComplete: false,
      projects: [
        { project: "green", projectType: "service", result: { case: "breakageDegree", value: 0 } },
        { project: "broken", projectType: "future-type", result: { case: "breakageDegree", value: 0.25 } },
        { project: "unknown", projectType: "", result: { case: undefined } },
      ],
      nextPageToken: "next+/=",
    }),
  };
  const paths = new StovepipePaths("/stovepipe");
  const app = createStovepipeWeb({
    service,
    paths,
    queues: [{ name: "repo/main" }],
    ...options,
  });
  return { service, paths, app };
}
describe("Stovepipe page loading", () => {
  it.each(["0", "01", "-1", "9223372036854775808", "1e3"])("rejects and does not request an invalid ID %s", async requestId => {
    const { app, service, paths } = createPageTestContext();
    expect(await app.handle({ path: paths.request(summary.queue, requestId), search: new URLSearchParams() })).toMatchObject({
      kind: "render", model: { requestId, history: { ok: false }, projectStatus: { ok: false } },
    });
    expect(service.getRequestHistoryByID).not.toHaveBeenCalled();
  });

  it("loads only broken projects and preserves exact identities, timestamps and continuation URLs", async () => {
    const { app, service, paths } = createPageTestContext();
    const project = "//services/checkout:api?x=1&y=2#unit";
    vi.mocked(service.listBrokenProjects).mockResolvedValue({
      projects: [{ project, requestId: summary.requestId, firstBrokenRequestId: 7n, brokenSinceMs: 9007199254740993n }],
      nextPageToken: "next+/=",
    });
    const controller = new AbortController();
    const result = await app.handle({
      path: paths.queue("repo/main"),
      search: new URLSearchParams({ view: "broken-projects", page: "opaque+/=" }),
      signal: controller.signal,
    });
    expect(service.listBrokenProjects).toHaveBeenCalledWith(
      { queue: "repo/main", pageSize: 50, pageToken: "opaque+/=" }, { signal: controller.signal },
    );
    expect(service.list).not.toHaveBeenCalled();
    expect(service.listOpenIssues).not.toHaveBeenCalled();
    expect(service.getRequestHistoryByID).not.toHaveBeenCalled();
    expect(result).toMatchObject({
      kind: "render", model: {
        kind: "broken-projects", latestHref: paths.brokenProjects("repo/main"), showLatestLink: true,
        brokenProjects: { ok: true, data: {
          projects: [{
            project, historyHref: paths.projectHistory("repo/main", project), brokenSinceMs: "9007199254740993",
            firstBrokenRequestId: "7", firstBrokenRequestHref: paths.request("repo/main", "7"),
            requestId: summary.requestId.toString(), requestHref: paths.request("repo/main", summary.requestId),
          }],
          firstHref: paths.brokenProjects("repo/main"), nextHref: paths.brokenProjects("repo/main", "next+/="),
        } },
      },
    });
  });

  it.each(["", "more+/="])("keeps empty broken-project pages and their continuation (%s)", async nextPageToken => {
    const { app, service, paths } = createPageTestContext();
    vi.mocked(service.listBrokenProjects).mockResolvedValue({ projects: [], nextPageToken });
    const result = await app.handle({
      path: paths.queue("repo/main"), search: new URLSearchParams({ view: "broken-projects" }),
    });
    expect(result).toMatchObject({ kind: "render", model: { brokenProjects: { ok: true, data: {
      projects: [], firstHref: null, nextHref: nextPageToken ? paths.brokenProjects("repo/main", nextPageToken) : null,
    } } } });
  });

  it("does not read broken projects for unknown queues or denied access", async () => {
    const { app, service, paths } = createPageTestContext();
    expect(await app.handle({ path: paths.queue("unknown"), search: new URLSearchParams({ view: "broken-projects" }) })).toEqual({ kind: "not-found" });
    const denied = createStovepipeWeb({ service, paths, queues: [{ name: "repo/main" }], authorize: () => false });
    expect(await denied.handle({ path: paths.queue("repo/main"), search: new URLSearchParams({ view: "broken-projects" }) })).toEqual({ kind: "forbidden" });
    expect(service.listBrokenProjects).not.toHaveBeenCalled();
  });

  it("contains broken-project service failures without exposing backend diagnostics", async () => {
    const { app, service, paths } = createPageTestContext();
    vi.mocked(service.listBrokenProjects).mockRejectedValue(new Error("private storage details"));
    const result = await app.handle({ path: paths.queue("repo/main"), search: new URLSearchParams({ view: "broken-projects" }) });
    expect(result).toMatchObject({ kind: "render", model: { kind: "broken-projects", brokenProjects: { ok: false } } });
    expect(JSON.stringify(result)).not.toContain("private storage details");
  });

  it("loads only open issues for the queue tab and preserves identities and opaque cursors", async () => {
    const { app, service, paths } = createPageTestContext();
    vi.mocked(service.listOpenIssues).mockResolvedValue({
      issues: [{ taskId: "build/test", unitId: "", requestId: summary.requestId, changedAtMs: 9007199254740993n }],
      nextPageToken: "next+/=",
    });
    const controller = new AbortController();
    const result = await app.handle({
      path: paths.queue("repo/main"), search: new URLSearchParams({ view: "issues", page: "opaque+/=" }),
      signal: controller.signal,
    });
    expect(service.listOpenIssues).toHaveBeenCalledWith(
      { queue: "repo/main", pageSize: 50, pageToken: "opaque+/=" }, { signal: controller.signal },
    );
    expect(service.list).not.toHaveBeenCalled();
    expect(service.getRequestHistoryByID).not.toHaveBeenCalled();
    expect(result).toMatchObject({
      kind: "render",
      model: {
        kind: "issues", latestHref: paths.openIssues("repo/main"), showLatestLink: true,
        issues: { ok: true, data: {
          issues: [{
            taskId: "build/test", unitId: "", firstSeenAtMs: "9007199254740993",
            requestId: summary.requestId.toString(), requestHref: paths.request("repo/main", summary.requestId),
            historyHref: paths.issueHistory("repo/main", "build/test", ""),
          }],
          nextHref: paths.openIssues("repo/main", "next+/="),
        } },
      },
    });
  });

  it("does not call issue storage for an unknown queue or denied access", async () => {
    const { app, service, paths } = createPageTestContext();
    expect(await app.handle({ path: paths.queue("unknown"), search: new URLSearchParams({ view: "issues" }) })).toEqual({ kind: "not-found" });
    const denied = createStovepipeWeb({ service, paths, queues: [{ name: "repo/main" }], authorize: () => false });
    expect(await denied.handle({ path: paths.queue("repo/main"), search: new URLSearchParams({ view: "issues" }) })).toEqual({ kind: "forbidden" });
    expect(service.listOpenIssues).not.toHaveBeenCalled();
  });

  it("contains issue-service failures in the page section without exposing backend diagnostics", async () => {
    const { app, service, paths } = createPageTestContext();
    vi.mocked(service.listOpenIssues).mockRejectedValue(new Error("private issue-service detail"));
    const result = await app.handle({ path: paths.queue("repo/main"), search: new URLSearchParams({ view: "issues" }) });
    expect(result).toMatchObject({ kind: "render", model: { kind: "issues", issues: { ok: false } } });
    expect(JSON.stringify(result)).not.toContain("private issue-service detail");
  });

  it("keeps overlapping loads bound to their own host logging callbacks", async () => {
    const { app, service, paths } = createPageTestContext();
    let release!: () => void;
    const ready = new Promise<void>((resolve) => {
      release = resolve;
    });
    const error = new Error("private upstream detail");
    vi.mocked(service.list).mockImplementation(async () => {
      await ready;
      throw error;
    });
    const first = vi.fn();
    const second = vi.fn();
    const path = paths.queue("repo/main");
    const pending = [
      app.handle({
        path, search: new URLSearchParams(),
        requestId: "first", onLog: first,
      }),
      app.handle({
        path, search: new URLSearchParams(),
        requestId: "second", onLog: second,
      }),
    ];
    release();
    const results = await Promise.all(pending);

    expect(first).toHaveBeenCalledOnce();
    expect(second).toHaveBeenCalledOnce();
    expect(first).toHaveBeenCalledWith("warn", "Stovepipe page section failed", {
      requestId: "first", path, section: "queue requests", error,
    });
    expect(second).toHaveBeenCalledWith("warn", "Stovepipe page section failed", {
      requestId: "second", path, section: "queue requests", error,
    });
    expect(JSON.stringify(results)).not.toContain("private upstream detail");
  });

  it("retains the page result when log delivery throws", async () => {
    const { app, service, paths } = createPageTestContext();
    vi.mocked(service.list).mockRejectedValue(new Error("private upstream detail"));
    const result = await app.handle({
      path: paths.queue("repo/main"), search: new URLSearchParams(),
      onLog: () => {
        throw new Error("logging unavailable");
      },
    });
    expect(result).toMatchObject({ kind: "render", model: { requests: { ok: false } } });
    expect(JSON.stringify(result)).not.toContain("private upstream detail");
  });

  it("reports and rethrows unexpected page failures without replacing the cause", async () => {
    const { service, paths } = createPageTestContext();
    const error = new Error("invalid host configuration");
    const onLog = vi.fn(() => {
      throw new Error("logging unavailable");
    });
    const app = createStovepipeWeb({
      service: () => { throw error; },
      paths,
      queues: [{ name: "repo/main" }],
    });
    const path = paths.queue("repo/main");
    await expect(app.handle({
      path, search: new URLSearchParams(), requestId: "failed", onLog,
    })).rejects.toBe(error);
    expect(onLog).toHaveBeenCalledWith("error", "Web page load failed", {
      requestId: "failed", path, error,
    });
  });
  it("uses backend queue cursors and links each request by its ID", async () => {
    const { service, app, paths } = createPageTestContext();
    vi.mocked(service.list).mockResolvedValue({
      requests: [summary, { ...summary, requestId: 7n }],
      nextPageToken: "older+/page",
    });
    const result = await app.handle({
      path: paths.queue("repo/main"),
      search: new URLSearchParams({ page: "opaque+/cursor" }),
    });
    expect(service.list).toHaveBeenCalledWith(
      { queue: "repo/main", pageSize: 50, pageToken: "opaque+/cursor" },
      {},
    );
    if (
      result.kind !== "render" ||
      result.model.kind !== "queue" ||
      !result.model.requests.ok
    )
      throw new Error("No queue page");
    expect(result.model.requests.data.nextHref).toBe(
      paths.queue("repo/main", "older+/page"),
    );
    expect(
      result.model.requests.data.requests.map((request) => request.href),
    ).toEqual([
      paths.request("repo/main", summary.requestId),
      paths.request("repo/main", "7"),
    ]);
    expect(service.getRequestHistoryByID).not.toHaveBeenCalled();
    expect(service.getProjectStatusByID).not.toHaveBeenCalled();
    expect(result.model.requests.data.requests).toEqual([
      expect.objectContaining({ projectCount: 51, brokenProjectCount: 2 }),
      expect.objectContaining({ projectCount: 51, brokenProjectCount: 2 }),
    ]);
  });
  it("loads the current summary and events by ID without reconstructing state from history", async () => {
    const { app, service, paths } = createPageTestContext();
    const signal = new AbortController().signal;
    const result = await app.handle({
      path: paths.request("repo/main", summary.requestId),
      search: new URLSearchParams(),
      signal,
    });
    expect(service.getRequestHistoryByID).toHaveBeenCalledWith(
      { queue: "repo/main", requestId: summary.requestId },
      { signal },
    );
    expect(service.getProjectStatusByID).toHaveBeenCalledWith(
      { queue: summary.queue, requestId: summary.requestId, projects: [], pageSize: 50, pageToken: "" },
      { signal },
    );
    expect(result).toMatchObject({
      kind: "render",
      model: {
        kind: "request",
        requestId: summary.requestId.toString(),
        history: {
          ok: true,
          data: {
            request: {
              id: summary.requestId.toString(),
              changeUri: summary.changeUri,
              baseUri: summary.baseUri,
              state: "future_state",
              updatedAtMs: "9007199254740993",
              acceptedAtMs: "100",
              outcomeReason: "future_reason",
              projectCount: 51,
              brokenProjectCount: 2,
            },
            events: [{ label: "future_event", outcomeReason: "event_reason" }],
          },
        },
      },
    });
    expect(service.list).not.toHaveBeenCalled();
    expect(() => JSON.stringify(result)).not.toThrow();
  });
  it.each([
    ProjectAnalysisDecision.UNKNOWN,
    ProjectAnalysisDecision.ENABLED,
    ProjectAnalysisDecision.DISABLED,
  ])("retains project-analysis decision %s from the summary", async decision => {
    const { app, service, paths } = createPageTestContext();
    vi.mocked(service.getRequestHistoryByID).mockResolvedValue({
      requestSummary: { ...summary, projectAnalysisDecision: decision },
      events: [],
    });
    const result = await app.handle({
      path: paths.request("repo/main", summary.requestId),
      search: new URLSearchParams(),
    });
    expect(result).toMatchObject({
      kind: "render",
      model: {
        kind: "request",
        history: {
          ok: true,
          data: { request: { projectAnalysisDecision: decision } },
        },
      },
    });
  });
  it("retains the current summary when there are no retained events", async () => {
    const { app, service, paths } = createPageTestContext();
    vi.mocked(service.getRequestHistoryByID).mockResolvedValue({
      requestSummary: summary,
      events: [],
    });
    const result = await app.handle({
      path: paths.request("repo/main", summary.requestId),
      search: new URLSearchParams(),
    });
    expect(result).toMatchObject({
      kind: "render",
      model: {
        history: {
          ok: true,
          data: { request: { state: "future_state" }, events: [] },
        },
      },
    });
  });
  it("shows a recorded fix report with the retained time and fix identity", async () => {
    const { app, service, paths } = createPageTestContext();
    vi.mocked(service.getRequestHistoryByID).mockResolvedValue({ requestSummary: summary, events: [{
      eventId: "dispatch", timestampMs: 175n, occurrence: { case: "event", value: "fix_dispatched" },
      outcomeReason: "", data: { payload: { case: "fixDispatched", value: { executorId: "repair", fixId: "fix/7?attempt=2" } } },
    }] });
    const result = await app.handle({ path: paths.request(summary.queue, summary.requestId), search: new URLSearchParams({ view: "history" }) });
    expect(result).toMatchObject({ model: { history: { data: { events: [{
      label: "Fix dispatched", timestampMs: "175", details: [
        { label: "Executor ID", value: "repair" }, { label: "Fix ID", value: "fix/7?attempt=2" },
      ],
    }] } } } });
  });
  it.each([
    { changeUrl: "https://example.com/pull/7", reused: true, label: "Reused change", clickable: true },
    { changeUrl: "javascript:alert(1)", reused: false, label: "Published change", clickable: false },
  ])("shows a verified availability occurrence: $changeUrl", async ({ changeUrl, reused, label, clickable }) => {
    const { app, service, paths } = createPageTestContext();
    vi.mocked(service.getRequestHistoryByID).mockResolvedValue({ requestSummary: summary, events: [{
      eventId: "availability", timestampMs: 200n, occurrence: { case: "event", value: "fix_available" }, outcomeReason: "",
      data: { payload: { case: "fixAvailable", value: { executorId: "repair", fixId: "7", changeUrl, reused } } },
    }] });
    const result = await app.handle({ path: paths.request(summary.queue, summary.requestId), search: new URLSearchParams() });
    expect(result).toMatchObject({ model: { history: { data: { events: [{ label: "Fix available", timestampMs: "200", details: [
      { label, value: changeUrl, ...(clickable ? { href: changeUrl } : {}) }, { label: "Executor ID", value: "repair" }, { label: "Fix ID", value: "7" },
    ] }] } } } });
    if (!clickable) expect(JSON.stringify(result)).not.toContain('"href":"javascript:');
  });
  it.each([
    ...(["requestState", "buildTriggered", "buildFinished", "buildAnalysisAbandoned", "issueTrackingAbandoned"] as const).map((eventCase) => ({
      name: eventCase,
      data: { payload: { case: eventCase, value: { buildId: "runner/build/7?attempt=2" } } },
      details: [{ label: "Build ID", value: "runner/build/7?attempt=2" }],
    })),
    { name: "green validation", data: { payload: { case: "validationFactRecorded", value: { factDegree: 0 } } }, details: [{ label: "Breakage degree", value: "0" }] },
    { name: "partial breakage", data: { payload: { case: "validationFactRecorded", value: { factDegree: 0.25 } } }, details: [{ label: "Breakage degree", value: "0.25" }] },
    { name: "no project facts", data: { payload: { case: "projectFactsRecorded", value: { projectFactCount: 0n, brokenProjectFactCount: 0n } } }, details: [{ label: "Project facts", value: "0" }, { label: "Broken project facts", value: "0" }] },
    { name: "large project count", data: { payload: { case: "projectFactsRecorded", value: { projectFactCount: 9007199254740993n, brokenProjectFactCount: 0n } } }, details: [{ label: "Project facts", value: "9007199254740993" }, { label: "Broken project facts", value: "0" }] },
    { name: "green project facts", data: { payload: { case: "projectFactsRecorded", value: { projectFactCount: 51n, brokenProjectFactCount: 0n } } }, details: [{ label: "Project facts", value: "51" }, { label: "Broken project facts", value: "0" }] },
    { name: "broken project facts", data: { payload: { case: "projectFactsRecorded", value: { projectFactCount: 51n, brokenProjectFactCount: 2n } } }, details: [{ label: "Project facts", value: "51" }, { label: "Broken project facts", value: "2" }] },
    { name: "analysis with no issues", data: { payload: { case: "buildAnalysisCompleted", value: { buildId: "build/7", issueCount: 0n } } }, details: [{ label: "Build ID", value: "build/7" }, { label: "Issues", value: "0" }] },
    { name: "large issue count", data: { payload: { case: "buildAnalysisCompleted", value: { buildId: "build/7", issueCount: 9007199254740993n } } }, details: [{ label: "Build ID", value: "build/7" }, { label: "Issues", value: "9007199254740993" }] },
    ...["reconciled", "suppressed_cancelled", "suppressed_task_wide_issue"].map((closureMode) => ({
      name: closureMode,
      data: { payload: { case: "issuesReconciled" as const, value: { buildId: "build/7", closureMode } } },
      details: [{ label: "Build ID", value: "build/7" }, { label: "Closure mode", value: closureMode }],
    })),
    ...([
      { eventCase: "fixSubmitted", fixId: "fix/7?attempt=2", reason: "" },
      { eventCase: "fixSubmissionSkipped", fixId: "", reason: "no_open_issue" },
      { eventCase: "fixSubmissionAbandoned", fixId: "", reason: "acceptance_unknown" },
    ] as const).map(({ eventCase, fixId, reason }) => ({
      name: eventCase,
      data: { payload: { case: eventCase, value: { buildId: "build/7", taskId: "test", unitId: "//pkg:test", executorId: "repair", fixId, reason } } },
      details: [
        { label: "Build ID", value: "build/7" }, { label: "Task ID", value: "test" },
        { label: "Unit ID", value: "//pkg:test" }, { label: "Executor ID", value: "repair" },
        ...(fixId ? [{ label: "Fix ID", value: fixId }] : [{ label: "Reason", value: reason }]),
      ],
    })),
    { name: "task wide repair", data: { payload: { case: "fixSubmissionSkipped", value: { buildId: "build/7", taskId: "test", unitId: "", executorId: "repair", fixId: "", reason: "no_open_issue" } } }, details: [{ label: "Build ID", value: "build/7" }, { label: "Task ID", value: "test" }, { label: "Executor ID", value: "repair" }, { label: "Reason", value: "no_open_issue" }] },
    { name: "missing metadata", data: undefined, details: [] },
    { name: "unknown metadata", data: { payload: { case: undefined } }, details: [] },
    { name: "empty build ID", data: { payload: { case: "buildTriggered", value: { buildId: "" } } }, details: [] },
  ] satisfies { name: string; data: HistoryEvent["data"]; details: { label: string; value: string }[] }[])("exposes serializable history details for $name", async ({ data, details }) => {
    const { app, service, paths } = createPageTestContext();
    vi.mocked(service.getRequestHistoryByID).mockResolvedValue({
      requestSummary: summary,
      events: [{ eventId: "e1", timestampMs: 100n, occurrence: { case: "event", value: "retained_event" }, outcomeReason: "", data }],
    });
    const result = await app.handle({
      path: paths.request(summary.queue, summary.requestId), search: new URLSearchParams(),
    });
    expect(result).toMatchObject({ kind: "render", model: { history: { ok: true, data: { events: [{ details }] } } } });
    expect(() => JSON.stringify(result)).not.toThrow();
  });
  it.each([
    ...(["requestState", "buildTriggered", "buildFinished", "buildAnalysisAbandoned", "issueTrackingAbandoned"] as const).map((eventCase) => ({
      payload: { case: eventCase, value: { buildId: "runner/build/7?attempt=2" } },
    })),
    { payload: { case: "buildAnalysisCompleted", value: { buildId: "runner/build/7?attempt=2", issueCount: 0n } } },
    { payload: { case: "issuesReconciled", value: { buildId: "runner/build/7?attempt=2", closureMode: "" } } },
    ...(["fixSubmitted", "fixSubmissionSkipped", "fixSubmissionAbandoned"] as const).map((eventCase) => ({
      payload: { case: eventCase, value: { buildId: "runner/build/7?attempt=2", taskId: "", unitId: "", executorId: "", fixId: "", reason: "" } },
    })),
  ] satisfies NonNullable<HistoryEvent["data"]>[])("resolves $payload.case build links with the opaque ID and queue", async (data) => {
    const href = "https://builds.example.test/pipeline/builds/7?attempt=2";
    const resolveBuildUrl = vi.fn(() => href);
    const { app, service, paths } = createPageTestContext({ resolveBuildUrl });
    vi.mocked(service.getRequestHistoryByID).mockResolvedValue({
      requestSummary: summary,
      events: [{
        eventId: "e1", timestampMs: 100n, occurrence: { case: "event", value: "retained_event" }, outcomeReason: "",
        data,
      }],
    });
    const result = await app.handle({ path: paths.request(summary.queue, summary.requestId), search: new URLSearchParams() });
    expect(resolveBuildUrl).toHaveBeenCalledExactlyOnceWith({ queue: summary.queue, buildId: "runner/build/7?attempt=2" });
    expect(result).toMatchObject({ kind: "render", model: { history: { ok: true, data: { events: [{
      details: expect.arrayContaining([{ label: "Build ID", value: "runner/build/7?attempt=2", href }]),
    }] } } } });
    expect(() => JSON.stringify(result)).not.toThrow();
  });
  it.each([undefined, "", "not a URL", "/build/7", "//builds.example.test/7", "javascript:alert(1)", "data:text/html,build"])("leaves build IDs as text when the resolver returns %j", async (href) => {
    const { app, service, paths } = createPageTestContext({ resolveBuildUrl: () => href });
    vi.mocked(service.getRequestHistoryByID).mockResolvedValue({
      requestSummary: summary,
      events: [{
        eventId: "e1", timestampMs: 100n, occurrence: { case: "event", value: "build_triggered" }, outcomeReason: "",
        data: { payload: { case: "buildTriggered", value: { buildId: "runner/build/7" } } },
      }],
    });
    const result = await app.handle({ path: paths.request(summary.queue, summary.requestId), search: new URLSearchParams() });
    if (result.kind !== "render" || result.model.kind !== "request" || !result.model.history.ok)
      throw new Error("No history page");
    expect(result.model.history.data.events[0]?.details).toEqual([{ label: "Build ID", value: "runner/build/7" }]);
  });
  it("does not resolve links for metadata without a build ID", async () => {
    const resolveBuildUrl = vi.fn(() => "https://builds.example.test/7");
    const { app, service, paths } = createPageTestContext({ resolveBuildUrl });
    const metadata: HistoryEvent["data"][] = [
      undefined,
      { payload: { case: "validationFactRecorded", value: { factDegree: 0 } } },
      { payload: { case: "buildTriggered", value: { buildId: "" } } },
    ];
    vi.mocked(service.getRequestHistoryByID).mockResolvedValue({
      requestSummary: summary,
      events: metadata.map((data, index): HistoryEvent => ({
        eventId: String(index), timestampMs: 100n, occurrence: { case: "event", value: "retained_event" }, outcomeReason: "", data,
      })),
    });
    const result = await app.handle({ path: paths.request(summary.queue, summary.requestId), search: new URLSearchParams() });
    expect(result).toMatchObject({ kind: "render", model: { history: { ok: true } } });
    expect(resolveBuildUrl).not.toHaveBeenCalled();
  });
  it.each([
    { name: "missing summary", requestSummary: undefined },
    { name: "another request", requestSummary: { ...summary, requestId: 7n } },
    { name: "another queue", requestSummary: { ...summary, queue: "other" } },
  ])("rejects history with $name", async ({ requestSummary }) => {
    const { app, service, paths } = createPageTestContext();
    vi.mocked(service.getRequestHistoryByID).mockResolvedValue({
      requestSummary,
      events: [],
    });
    const result = await app.handle({
      path: paths.request("repo/main", summary.requestId),
      search: new URLSearchParams(),
    });
    expect(result).toMatchObject({
      kind: "render",
      model: { history: { ok: false } },
    });
  });
  it("renders a section error if history is unavailable", async () => {
    const { app, service, paths } = createPageTestContext();
    vi.mocked(service.getRequestHistoryByID).mockRejectedValue(
      new Error("unavailable"),
    );
    const result = await app.handle({
      path: paths.request("repo/main", summary.requestId),
      search: new URLSearchParams(),
    });
    expect(result).toMatchObject({
      kind: "render",
      model: { requestId: summary.requestId.toString(), history: { ok: false } },
    });
  });
  it("blocks unauthorized loads before calling the service", async () => {
    const { service, paths } = createPageTestContext();
    const app = createStovepipeWeb({
      service,
      paths,
      queues: [{ name: "repo/main" }],
      authorize: () => false,
    });
    const result = await app.handle({
      path: paths.request("repo/main", summary.requestId),
      search: new URLSearchParams(),
    });
    expect(result).toEqual({ kind: "forbidden" });
    expect(service.getRequestHistoryByID).not.toHaveBeenCalled();
    expect(service.getProjectStatusByID).not.toHaveBeenCalled();
  });
  it.each([
    "/other",
    "/stovepipe/%",
    "/stovepipe/unknown",
    "/stovepipe/repo%2Fmain/change/uri",
    "/stovepipe/repo%2Fmain/change/uri/projects.json",
    "/stovepipe/repo%2Fmain/request/",
    "/stovepipe/repo%2Fmain/request/7/extra",
  ])("rejects invalid or removed route %s", async (path) => {
    const { app, service } = createPageTestContext();
    expect(
      await app.handle({ path, search: new URLSearchParams() }),
    ).toEqual({ kind: "not-found" });
    expect(service.list).not.toHaveBeenCalled();
    expect(service.getRequestHistoryByID).not.toHaveBeenCalled();
    expect(service.getProjectStatusByID).not.toHaveBeenCalled();
  });

  it("loads recorded projects by exact request ID and preserves opaque cursors and int64 precision", async () => {
    const { app, service, paths } = createPageTestContext();
    const result = await app.handle({
      path: paths.request(summary.queue, summary.requestId),
      search: new URLSearchParams({ projects: "opaque+/=" }),
    });
    expect(service.getProjectStatusByID).toHaveBeenCalledWith({
      queue: summary.queue, requestId: summary.requestId,
      projects: [], pageSize: 50, pageToken: "opaque+/=",
    }, {});
    expect(result).toMatchObject({ kind: "render", model: { projectStatus: {
      ok: true,
      data: {
        requestState: "processing",
        updatedAtMs: "9007199254740993",
        repositoryBreakageDegree: 0,
        complete: false,
        projects: [
          { project: "green", historyHref: paths.projectHistory("repo/main", "green"), projectType: "service", breakageDegree: 0, issuesHref: null },
          { project: "broken", historyHref: paths.projectHistory("repo/main", "broken"), projectType: "future-type", breakageDegree: 0.25,
            issuesHref: paths.projectIssues(summary.queue, summary.requestId, "broken", "opaque+/=", 50) },
          { project: "unknown", historyHref: paths.projectHistory("repo/main", "unknown"), projectType: "", breakageDegree: null, issuesHref: null },
        ],
        firstHref: paths.request(summary.queue, summary.requestId),
        nextHref: paths.request(summary.queue, summary.requestId, "next+/="),
      },
    } } });
    expect(() => JSON.stringify(result)).not.toThrow();
  });

  it.each([25, 100, 200])("requests %s project results and preserves the size in pagination links", async (pageSize) => {
    const { app, service, paths } = createPageTestContext();
    const result = await app.handle({
      path: paths.request(summary.queue, summary.requestId),
      search: new URLSearchParams({ projects: "opaque+/=", projectPageSize: String(pageSize) }),
    });
    expect(service.getProjectStatusByID).toHaveBeenCalledWith({
      queue: summary.queue, requestId: summary.requestId,
      projects: [], pageSize, pageToken: "opaque+/=",
    }, {});
    expect(result).toMatchObject({ kind: "render", model: { projectStatus: {
      ok: true, data: {
        pageSize,
        firstHref: paths.request(summary.queue, summary.requestId) + `?projectPageSize=${pageSize}`,
        nextHref: paths.request(summary.queue, summary.requestId) + `?projects=next%2B%2F%3D&projectPageSize=${pageSize}`,
      },
    } } });
  });

  it.each(["", "0", "-1", "201", "25.5", "invalid"])("uses 50 project results for an invalid page size %j", async (projectPageSize) => {
    const { app, service, paths } = createPageTestContext();
    await app.handle({
      path: paths.request(summary.queue, summary.requestId),
      search: new URLSearchParams({ projectPageSize }),
    });
    expect(service.getProjectStatusByID).toHaveBeenCalledWith({
      queue: summary.queue, requestId: summary.requestId,
      projects: [], pageSize: 50, pageToken: "",
    }, {});
  });

  it.each([
    { name: "queue", overrides: { queue: "other" } },
    { name: "request ID", overrides: { requestId: 8n } },
    { name: "project degree", overrides: { projects: [{ project: "invalid", projectType: "", result: { case: "breakageDegree", value: NaN } }] } },
    { name: "repository degree", overrides: { repositoryResult: { case: "repositoryBreakageDegree", value: 1.1 } } },
  ] satisfies { name: string; overrides: Partial<ProjectStatus> }[])("rejects mismatched or malformed project status: $name", async ({ overrides }) => {
    const { app, service, paths } = createPageTestContext();
    const original = await service.getProjectStatusByID({
      queue: summary.queue, requestId: summary.requestId, projects: [], pageSize: 50, pageToken: "",
    });
    vi.mocked(service.getProjectStatusByID).mockResolvedValue({
      ...original, ...overrides,
    });
    const result = await app.handle({
      path: paths.request(summary.queue, summary.requestId), search: new URLSearchParams(),
    });
    expect(result).toMatchObject({
      kind: "render", model: { history: { ok: true }, projectStatus: { ok: false } },
    });
  });

  it("loads history independently when the project read fails without leaking diagnostics", async () => {
    const { app, service, paths } = createPageTestContext();
    vi.mocked(service.getProjectStatusByID).mockRejectedValue(new Error("private diagnostic"));
    const result = await app.handle({
      path: paths.request(summary.queue, summary.requestId), search: new URLSearchParams(),
    });
    expect(result).toMatchObject({
      kind: "render", model: { history: { ok: true }, projectStatus: { ok: false } },
    });
    expect(JSON.stringify(result)).not.toContain("private diagnostic");
  });

  it("keeps unknown repository results and empty complete pages distinct from green", async () => {
    const { app, service, paths } = createPageTestContext();
    vi.mocked(service.getProjectStatusByID).mockResolvedValue({
      queue: summary.queue, requestId: summary.requestId, requestState: "succeeded", updatedAtMs: 0n,
      repositoryResult: { case: undefined }, projectResultsComplete: true,
      projects: [], nextPageToken: "",
    });
    const result = await app.handle({
      path: paths.request(summary.queue, summary.requestId), search: new URLSearchParams(),
    });
    expect(result).toMatchObject({ kind: "render", model: { projectStatus: {
      ok: true, data: {
        repositoryBreakageDegree: null, complete: true, projects: [],
        firstHref: null, nextHref: null,
      },
    } } });
  });
});

it.each(["open", "reported"])("loads request issues with %s events and preserves opaque continuation tokens", async kind => {
  const { app, service, paths } = createPageTestContext();
  const signal = new AbortController().signal;
  vi.mocked(service.getIssuesByRequestID).mockResolvedValue({
    issues: [{ taskId: "build/test", unitId: "//pkg:a", kind, buildId: "runner/7", firstSeenBuildId: "runner/7" }],
    status: "in_progress", nextPageToken: "next+/=",
  });
  await app.handle({ path: paths.request("repo/main", summary.requestId), search: new URLSearchParams() });
  expect(service.getIssuesByRequestID).not.toHaveBeenCalled();
  const result = await app.handle({ path: paths.request("repo/main", summary.requestId),
    search: new URLSearchParams({ view: "issues", issues: "opaque+/=" }), signal });
  expect(service.getIssuesByRequestID).toHaveBeenCalledWith(
    { queue: "repo/main", requestId: summary.requestId, pageSize: 50, pageToken: "opaque+/=" }, { signal },
  );
  expect(result).toMatchObject({ kind: "render", model: { kind: "request", requestIssues: { ok: true, data: {
    status: "in_progress", firstHref: paths.requestIssues("repo/main", summary.requestId),
    nextHref: paths.requestIssues("repo/main", summary.requestId, "next+/="),
    issues: [{ taskId: "build/test", unitId: "//pkg:a", kind, historyHref: paths.issueHistory("repo/main", "build/test", "//pkg:a") }],
  } } } });
});

it("loads fix attempts only on their tab, preserving milestones, opaque IDs and continuation", async () => {
  const { app, service, paths } = createPageTestContext();
  const path = paths.request(summary.queue, summary.requestId);
  await app.handle({ path, search: new URLSearchParams({ view: "history", fixes: "ignored" }) });
  expect(service.listFixAttemptsByRequestID).not.toHaveBeenCalled();
  vi.mocked(service.listFixAttemptsByRequestID).mockResolvedValue({
    fixAttempts: [
      { executorId: "repair", fixId: "run/1?x#y", availability: { case: "availableAtMs", value: 9007199254740993n }, submission: { case: undefined }, reportRecording: { case: undefined }, changeUrl: "https://example.test/pull/1" },
      { executorId: "repair", fixId: "2", reportRecording: { case: "reportRecordedAtMs", value: 10n }, submission: { case: undefined }, availability: { case: undefined }, changeUrl: "" },
      { executorId: "other", fixId: "2", submission: { case: "submittedAtMs", value: 9n }, availability: { case: "availableAtMs", value: 20n }, reportRecording: { case: undefined }, changeUrl: "javascript:alert(1)" },
    ],
    nextPageToken: "next+/=",
  });
  const signal = new AbortController().signal;
  const search = new URLSearchParams({ view: "fix-attempts", fixes: "opaque+/=" });
  const result = await app.handle({ path, search, signal });
  expect(service.listFixAttemptsByRequestID).toHaveBeenCalledExactlyOnceWith(
    { queue: summary.queue, requestId: BigInt(summary.requestId), pageSize: 50, pageToken: "opaque+/=" }, { signal },
  );
  expect(result).toMatchObject({ kind: "render", model: { fixAttempts: { ok: true, data: {
    attempts: [
      { executorId: "repair", fixId: "run/1?x#y", submittedAtMs: null, reportRecordedAtMs: null, availableAtMs: "9007199254740993", changeHref: "https://example.test/pull/1" },
      { executorId: "repair", fixId: "2", reportRecordedAtMs: "10", availableAtMs: null, changeHref: null },
      { executorId: "other", fixId: "2", submittedAtMs: "9", availableAtMs: "20", changeHref: null },
    ],
    nextPageToken: "next+/=",
  } } } });
  vi.mocked(service.listFixAttemptsByRequestID).mockRejectedValue(new Error("private failure"));
  expect(await app.handle({ path, search })).toMatchObject({ kind: "render", model: {
    history: { ok: true }, projectStatus: { ok: true },
    fixAttempts: { ok: false, error: expect.not.stringContaining("private failure") },
  } });
});

it("keeps request history and project results when the request issues read fails", async () => {
  const { app, service, paths } = createPageTestContext();
  vi.mocked(service.getIssuesByRequestID).mockRejectedValue(new Error("backend details"));
  const result = await app.handle({ path: paths.request("repo/main", summary.requestId), search: new URLSearchParams({ view: "issues" }) });
  expect(result).toMatchObject({ kind: "render", model: {
    history: { ok: true }, projectStatus: { ok: true },
    requestIssues: { ok: false, error: expect.not.stringContaining("backend details") },
  } });
});

it("reads projects only for a selected unit issue and preserves both pagination cursors", async () => {
  const { app, service, paths } = createPageTestContext();
  const path = paths.request("repo/main", summary.requestId);
  await app.handle({ path, search: new URLSearchParams({ view: "issues" }) });
  await app.handle({ path, search: new URLSearchParams({ view: "issues", issueTask: "test", issueUnit: "" }) });
  expect(service.listRequestProjectsByIssue).not.toHaveBeenCalled();
  vi.mocked(service.listRequestProjectsByIssue).mockResolvedValue({
    attributionComplete: true, nextPageToken: "next+/=",
    attributions: [{ taskId: "build/test", unitId: "//pkg:a?x#y", project: "project/one" }],
  });
  const signal = new AbortController().signal;
  const result = await app.handle({ path, signal, search: new URLSearchParams({
    view: "issues", issues: "issue+/=", issueTask: "build/test", issueUnit: "//pkg:a?x#y", affectedProjects: "projects+/=",
  }) });
  expect(service.listRequestProjectsByIssue).toHaveBeenCalledWith({ queue: "repo/main", requestId: summary.requestId,
    taskId: "build/test", unitId: "//pkg:a?x#y", pageSize: 50, pageToken: "projects+/=" }, { signal });
  expect(result).toMatchObject({ kind: "render", model: { issueProjects: { closeHref: paths.requestIssues("repo/main", summary.requestId, "issue+/="), result: { ok: true, data: {
    complete: true, projects: ["project/one"],
    firstHref: paths.issueProjects("repo/main", summary.requestId, "build/test", "//pkg:a?x#y", "issue+/="),
    nextHref: paths.issueProjects("repo/main", summary.requestId, "build/test", "//pkg:a?x#y", "issue+/=", "next+/="),
  } } } } });
});

it("rejects attribution for another issue without hiding the request issues", async () => {
  const { app, service, paths } = createPageTestContext();
  vi.mocked(service.listRequestProjectsByIssue).mockResolvedValue({
    attributionComplete: true, nextPageToken: "", attributions: [{ taskId: "wrong", unitId: "unit", project: "p" }],
  });
  const result = await app.handle({ path: paths.request("repo/main", summary.requestId), search: new URLSearchParams({ view: "issues", issueTask: "test", issueUnit: "unit" }) });
  expect(result).toMatchObject({ kind: "render", model: { requestIssues: { ok: true }, issueProjects: { result: { ok: false } } } });
});

it("loads a selected project's issues on demand with independent cursors and the selected page size", async () => {
  const { app, service, paths } = createPageTestContext();
  const path = paths.request("repo/main", summary.requestId);
  await app.handle({ path, search: new URLSearchParams() });
  await app.handle({ path, search: new URLSearchParams({ view: "history", project: "p" }) });
  expect(service.listRequestIssuesByProject).not.toHaveBeenCalled();
  vi.mocked(service.listRequestIssuesByProject).mockResolvedValue({
    attributionComplete: true, nextPageToken: "next+/=",
    attributions: [{ taskId: "test", unitId: "//pkg:failed", project: "project/one?x#y" }],
  });
  const signal = new AbortController().signal;
  const result = await app.handle({ path, signal, search: new URLSearchParams({
    project: "project/one?x#y", projects: "project+/=", projectPageSize: "25", projectIssues: "issues+/=",
  }) });
  expect(service.listRequestIssuesByProject).toHaveBeenCalledWith({ queue: "repo/main", requestId: summary.requestId,
    project: "project/one?x#y", pageSize: 50, pageToken: "issues+/=" }, { signal });
  expect(result).toMatchObject({ kind: "render", model: { projectIssues: {
    project: "project/one?x#y", closeHref: paths.request("repo/main", summary.requestId, "project+/=", 25),
    result: { ok: true, data: {
      complete: true, issues: [{ taskId: "test", unitId: "//pkg:failed" }],
      firstHref: paths.projectIssues("repo/main", summary.requestId, "project/one?x#y", "project+/=", 25),
      nextHref: paths.projectIssues("repo/main", summary.requestId, "project/one?x#y", "project+/=", 25, "next+/="),
    } },
  } } });
});

it("rejects another project's association without hiding its recorded statuses", async () => {
  const { app, service, paths } = createPageTestContext();
  vi.mocked(service.listRequestIssuesByProject).mockResolvedValue({
    attributionComplete: true, nextPageToken: "", attributions: [{ taskId: "test", unitId: "unit", project: "other" }],
  });
  const result = await app.handle({ path: paths.request("repo/main", summary.requestId), search: new URLSearchParams({ project: "p" }) });
  expect(result).toMatchObject({ kind: "render", model: { projectStatus: { ok: true }, projectIssues: { result: { ok: false } } } });
});

it.each(["", "//pkg:a/b?x=1#hash+%"])("loads retained history for the exact issue (%s) without unrelated reads", async unitId => {
  const { app, service, paths } = createPageTestContext();
  const taskId = "build/test?variant=1";
  vi.mocked(service.listIssueHistory).mockResolvedValue({ events: [
    { taskId, unitId, event: "reported", buildId: "runner/7", timestampMs: 9007199254740993n, firstSeenBuildId: "runner/1", requestId: 7n },
    { taskId, unitId, event: "future", buildId: "expired", timestampMs: 1000n, firstSeenBuildId: "", requestId: 0n },
  ], nextPageToken: "next+/=" });
  const url = new URL(paths.issueHistory("repo/main", taskId, unitId, "opaque+/="), "https://example.test");
  const signal = new AbortController().signal;
  const result = await app.handle({ path: url.pathname, search: url.searchParams, signal });
  expect(service.listIssueHistory).toHaveBeenCalledWith(
    { queue: "repo/main", taskId, unitId, pageSize: 50, pageToken: "opaque+/=" }, { signal },
  );
  expect(service.list).not.toHaveBeenCalled();
  expect(service.listOpenIssues).not.toHaveBeenCalled();
  expect(service.getRequestHistoryByID).not.toHaveBeenCalled();
  expect(service.getProjectStatusByID).not.toHaveBeenCalled();
  expect(result).toMatchObject({ kind: "render", model: { kind: "issue-history", showLatestLink: false, issueHistory: { ok: true, data: {
    taskId, unitId, firstHref: paths.issueHistory("repo/main", taskId, unitId),
    nextHref: paths.issueHistory("repo/main", taskId, unitId, "next+/="), events: [
      { timestampMs: "9007199254740993", requestHref: paths.requestIssues("repo/main", "7") },
      { event: "future", requestHref: null },
    ],
  } } } });
  expect(() => JSON.stringify(result)).not.toThrow();
});

it("sanitizes issue history failures", async () => {
  const { app, service, paths } = createPageTestContext();
  vi.mocked(service.listIssueHistory).mockRejectedValue(new Error("private history failure"));
  const url = new URL(paths.issueHistory("repo/main", "task", ""), "https://example.test");
  const result = await app.handle({ path: url.pathname, search: url.searchParams });
  expect(result).toMatchObject({ kind: "render", model: { kind: "issue-history", issueHistory: { ok: false, error: expect.stringContaining("Unable to load issue history") } } });
  expect(JSON.stringify(result)).not.toContain("private history failure");
});

it("rejects a unit without a history task and authorizes before reading history", async () => {
  const { app, service, paths } = createPageTestContext();
  const url = new URL(paths.issueHistory("repo/main", "", "//pkg:unit"), "https://example.test");
  expect(url.searchParams.get("unit")).toBe("//pkg:unit");
  expect(await app.handle({ path: url.pathname, search: url.searchParams })).toEqual({ kind: "not-found" });
  const denied = createStovepipeWeb({ service, paths, queues: [{ name: "repo/main" }], authorize: () => false });
  expect(await denied.handle({ path: paths.queue("repo/main"), search: new URLSearchParams({ view: "issue-history", task: "task" }) })).toEqual({ kind: "forbidden" });
  expect(service.listIssueHistory).not.toHaveBeenCalled();
});

it.each([
  ["request-issues", { issues: "cursor+/=" }, "getIssuesByRequestID"],
  ["fix-attempts", { fixes: "cursor+/=" }, "listFixAttemptsByRequestID"],
  ["issue-projects", { issueTask: "test", issueUnit: "//pkg:unit", affectedProjects: "cursor+/=" }, "listRequestProjectsByIssue"],
  ["project-issues", { project: "project/one?#", projectIssues: "cursor+/=" }, "listRequestIssuesByProject"],
] as const)("reads only the %s section", async (kind, search, target) => {
  const { app, service, paths } = createPageTestContext();
  const signal = new AbortController().signal;
  const result = await app.readRequestSection({ path: paths.request("repo/main", summary.requestId), search: new URLSearchParams(search), signal }, kind);
  expect(result).toMatchObject({ kind: "section", result: { ok: true } });
  expect(service[target]).toHaveBeenCalledExactlyOnceWith(expect.objectContaining({ queue: "repo/main", requestId: summary.requestId, pageToken: "cursor+/=" }), { signal });
  for (const [method, rpc] of Object.entries(service)) {
    if (method !== target) expect(rpc).not.toHaveBeenCalled();
  }
});

it("reads a project results page without fetching request history or issues", async () => {
  const { app, service, paths } = createPageTestContext();
  const signal = new AbortController().signal;
  const result = await app.readRequestSection({ path: paths.request("repo/main", summary.requestId),
    search: new URLSearchParams({ projects: "cursor+/=", projectPageSize: "25", project: "ignored" }), signal }, "project-results");
  expect(result).toMatchObject({ kind: "section", result: { ok: true, data: { pageSize: 25 } } });
  expect(service.getProjectStatusByID).toHaveBeenCalledExactlyOnceWith({
    queue: "repo/main", requestId: summary.requestId, pageToken: "cursor+/=", pageSize: 25, projects: [],
  }, { signal });
  for (const [method, rpc] of Object.entries(service)) {
    if (method !== "getProjectStatusByID") expect(rpc).not.toHaveBeenCalled();
  }
});

it("authorizes standalone section reads and rejects an incomplete selection", async () => {
  const { service, paths } = createPageTestContext();
  const authorize = vi.fn().mockReturnValueOnce(false).mockReturnValueOnce(false).mockReturnValueOnce(true);
  const app = createStovepipeWeb({ service, paths, queues: [{ name: "repo/main" }], authorize });
  const principal = { name: "reader" };
  const request = { path: paths.request("repo/main", summary.requestId), search: new URLSearchParams(), principal };
  await expect(app.readRequestSection(request, "request-issues")).resolves.toEqual({ kind: "forbidden" });
  await expect(app.readRequestSection(request, "fix-attempts")).resolves.toEqual({ kind: "forbidden" });
  expect(authorize).toHaveBeenCalledWith(principal, "repo/main");
  await expect(app.readRequestSection(request, "project-issues")).resolves.toEqual({ kind: "invalid" });
  expect(service.getIssuesByRequestID).not.toHaveBeenCalled();
  expect(service.listFixAttemptsByRequestID).not.toHaveBeenCalled();
  expect(service.listRequestIssuesByProject).not.toHaveBeenCalled();
});

it("loads project observations in backend order with exact identities and opaque continuation", async () => {
  const { app, service, paths } = createPageTestContext();
  const project = "//services/checkout:api?x=1&y=2#unit+%";
  vi.mocked(service.listProjectHistory).mockResolvedValue({ entries: [
    { project, requestId: 8n, degree: 0, timestampMs: 1000n, stateSource: "baseline_unchanged" },
    { project, requestId: 7n, degree: 1, timestampMs: 9007199254740993n, stateSource: "project_fact" },
  ], nextPageToken: "next+/=" });
  const url = new URL(paths.projectHistory("repo/main", project, "opaque+/="), "https://example.test");
  const signal = new AbortController().signal;
  const result = await app.handle({ path: url.pathname, search: url.searchParams, signal });
  expect(service.listProjectHistory).toHaveBeenCalledWith(
    { queue: "repo/main", project, pageSize: 50, pageToken: "opaque+/=" }, { signal },
  );
  expect(service.list).not.toHaveBeenCalled();
  expect(service.listBrokenProjects).not.toHaveBeenCalled();
  expect(service.getRequestHistoryByID).not.toHaveBeenCalled();
  expect(service.getProjectStatusByID).not.toHaveBeenCalled();
  expect(result).toMatchObject({ kind: "render", model: { kind: "project-history", showLatestLink: false, projectHistory: { ok: true, data: {
    project, firstHref: paths.projectHistory("repo/main", project),
    nextHref: paths.projectHistory("repo/main", project, "next+/="), entries: [
      { requestId: "8", degree: 0, timestampMs: "1000", stateSource: "baseline_unchanged", requestHref: paths.request("repo/main", "8") },
      { requestId: "7", degree: 1, timestampMs: "9007199254740993", stateSource: "project_fact", requestHref: paths.request("repo/main", "7") },
    ],
  } } } });
  expect(() => JSON.stringify(result)).not.toThrow();
});

it.each(["", "p"])("preserves project-history continuation when no observations match a batch (%s)", async project => {
  const { app, service, paths } = createPageTestContext();
  vi.mocked(service.listProjectHistory).mockResolvedValue({ entries: [], nextPageToken: "more" });
  const url = new URL(paths.projectHistory("repo/main", project), "https://example.test");
  expect(await app.handle({ path: url.pathname, search: url.searchParams })).toMatchObject({ kind: "render", model: {
    projectHistory: { ok: true, data: { entries: [], firstHref: null, nextHref: paths.projectHistory("repo/main", project, "more") } },
  } });
});

it("authorizes the queue before reading project history", async () => {
  const { app, service, paths } = createPageTestContext();
  expect(await app.handle({ path: paths.queue("repo/main"), search: new URLSearchParams({ view: "project-history" }) })).toMatchObject({ kind: "render", model: { kind: "queue-project-history" } });
  vi.mocked(service.listProjectHistory).mockClear();
  const denied = createStovepipeWeb({ service, paths, queues: [{ name: "repo/main" }], authorize: () => false });
  expect(await denied.handle({ path: paths.queue("repo/main"), search: new URLSearchParams({ view: "project-history", project: "p" }) })).toEqual({ kind: "forbidden" });
  expect(service.listProjectHistory).not.toHaveBeenCalled();
});

it("sanitizes project-history failures", async () => {
  const { app, service, paths } = createPageTestContext();
  vi.mocked(service.listProjectHistory).mockRejectedValue(new Error("private history failure"));
  const url = new URL(paths.projectHistory("repo/main", "p"), "https://example.test");
  const result = await app.handle({ path: url.pathname, search: url.searchParams });
  expect(result).toMatchObject({ kind: "render", model: { kind: "project-history", projectHistory: { ok: false, error: expect.stringContaining("Unable to load project history") } } });
  expect(JSON.stringify(result)).not.toContain("private history failure");
});

it("loads queue-wide project history without a filter and preserves projects within the same request", async () => {
  const { app, service, paths } = createPageTestContext();
  const project = "//services/checkout:api?x=1&y=2#unit";
  vi.mocked(service.listProjectHistory).mockResolvedValue({ entries: [
    { project, requestId: 7n, degree: 1, timestampMs: 9007199254740993n, stateSource: "project_fact" },
    { project: "other", requestId: 7n, degree: 0, timestampMs: 2000n, stateSource: "project_fact" },
  ], nextPageToken: "next+/=" });
  const url = new URL(paths.projectHistory("repo/main", "", "opaque+/="), "https://example.test");
  expect(url.searchParams.has("project")).toBe(false);
  const result = await app.handle({ path: url.pathname, search: url.searchParams });
  expect(service.listProjectHistory).toHaveBeenCalledWith(
    { queue: "repo/main", project: "", pageSize: 50, pageToken: "opaque+/=" }, {},
  );
  expect(service.list).not.toHaveBeenCalled();
  expect(result).toMatchObject({ kind: "render", model: {
    kind: "queue-project-history", showLatestLink: true, latestHref: paths.projectHistory("repo/main"),
    queues: [{ name: "repo/main", href: paths.projectHistory("repo/main") }],
    projectHistory: { ok: true, data: {
      project: "", firstHref: paths.projectHistory("repo/main"), nextHref: paths.projectHistory("repo/main", "", "next+/="),
      entries: [
        { project, historyHref: paths.projectHistory("repo/main", project), requestId: "7", timestampMs: "9007199254740993" },
        { project: "other", historyHref: paths.projectHistory("repo/main", "other"), requestId: "7" },
      ],
    } },
  } });
  expect(() => JSON.stringify(result)).not.toThrow();
});

it("lists tracked green and broken projects once each with history and request links", async () => {
  const { app, service, paths } = createPageTestContext();
  const project = "//services/analytics:api?foo=1&bar=2#unit";
  vi.mocked(service.listProjects).mockResolvedValue({ projects: [
    { project, degree: 0, requestId: 7n }, { project: "broken", degree: 1, requestId: 8n },
  ], nextPageToken: "next+/=" });
  const signal = new AbortController().signal;
  const url = new URL(paths.projects("repo/main", "opaque+/="), "https://example.test");
  const result = await app.handle({ path: url.pathname, search: url.searchParams, signal });
  expect(service.listProjects).toHaveBeenCalledWith({ queue: "repo/main", pageSize: 50, pageToken: "opaque+/=" }, { signal });
  expect(service.listBrokenProjects).not.toHaveBeenCalled();
  expect(service.listProjectHistory).not.toHaveBeenCalled();
  expect(result).toMatchObject({ kind: "render", model: { kind: "projects", latestHref: paths.projects("repo/main"), showLatestLink: true,
    projects: { ok: true, data: { firstHref: paths.projects("repo/main"), nextHref: paths.projects("repo/main", "next+/="), projects: [
      { project, degree: 0, historyHref: paths.projectHistory("repo/main", project), requestId: "7", requestHref: paths.request("repo/main", "7") },
      { project: "broken", degree: 1, historyHref: paths.projectHistory("repo/main", "broken") },
    ] } },
  } });
});

it("authorizes tracked-project listing and sanitizes failures", async () => {
  const { service, paths } = createPageTestContext();
  const app = createStovepipeWeb({ service, paths, queues: [{ name: "repo/main" }], authorize: () => false });
  const url = new URL(paths.projects("repo/main"), "https://example.test");
  expect(await app.handle({ path: url.pathname, search: url.searchParams })).toEqual({ kind: "forbidden" });
  expect(service.listProjects).not.toHaveBeenCalled();
  const allowed = createStovepipeWeb({ service, paths, queues: [{ name: "repo/main" }] });
  vi.mocked(service.listProjects).mockRejectedValue(new Error("private details"));
  const result = await allowed.handle({ path: url.pathname, search: url.searchParams });
  expect(result).toMatchObject({ kind: "render", model: { projects: { ok: false, error: expect.stringContaining("Unable to load tracked projects") } } });
  expect(JSON.stringify(result)).not.toContain("private details");
});

it("loads queue-wide issue history without filters and preserves issue identities and order", async () => {
  const { app, service, paths } = createPageTestContext();
  const taskId = "build/test?variant=1";
  const unitId = "//pkg:unit?x=1&y=2#hash+%";
  vi.mocked(service.listIssueHistory).mockResolvedValue({ events: [
    { taskId, unitId, event: "reported", buildId: "build/7", firstSeenBuildId: "build/1", requestId: 7n, timestampMs: 1000n },
    { taskId: "test", unitId: "", event: "closed", buildId: "build/7", firstSeenBuildId: "build/2", requestId: 7n, timestampMs: 9007199254740993n },
  ], nextPageToken: "next+/=" });
  const url = new URL(paths.issueHistory("repo/main", "", "", "opaque+/="), "https://example.test");
  expect(url.searchParams.has("task")).toBe(false);
  expect(url.searchParams.has("unit")).toBe(false);
  const signal = new AbortController().signal;
  const result = await app.handle({ path: url.pathname, search: url.searchParams, signal });
  expect(service.listIssueHistory).toHaveBeenCalledWith({ queue: "repo/main", taskId: "", unitId: "", pageSize: 50, pageToken: "opaque+/=" }, { signal });
  expect(service.list).not.toHaveBeenCalled();
  expect(service.listOpenIssues).not.toHaveBeenCalled();
  expect(result).toMatchObject({ kind: "render", model: { kind: "queue-issue-history", showLatestLink: true,
    latestHref: paths.issueHistory("repo/main"), queues: [{ name: "repo/main", href: paths.issueHistory("repo/main") }],
    issueHistory: { ok: true, data: { taskId: "", unitId: "", firstHref: paths.issueHistory("repo/main"),
      nextHref: paths.issueHistory("repo/main", "", "", "next+/="), events: [
        { taskId, unitId, timestampMs: "1000", historyHref: paths.issueHistory("repo/main", taskId, unitId) },
        { taskId: "test", unitId: "", event: "closed", timestampMs: "9007199254740993", historyHref: paths.issueHistory("repo/main", "test", "") },
      ],
    } },
  } });
  expect(() => JSON.stringify(result)).not.toThrow();
});

it("preserves continuation when a queue-wide issue-history batch has no retained events", async () => {
  const { app, service, paths } = createPageTestContext();
  vi.mocked(service.listIssueHistory).mockResolvedValue({ events: [], nextPageToken: "more" });
  const url = new URL(paths.issueHistory("repo/main"), "https://example.test");
  expect(await app.handle({ path: url.pathname, search: url.searchParams })).toMatchObject({ kind: "render", model: {
    kind: "queue-issue-history", issueHistory: { ok: true, data: { events: [], nextHref: paths.issueHistory("repo/main", "", "", "more") } },
  } });
});
