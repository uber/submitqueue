import { act, cleanup, fireEvent, render, screen, waitFor, within } from "../../platform/test/rtl.js";
import { afterEach, expect, it } from "vitest";
import { WebNavigationProvider } from "@submitqueue/web-platform";
import { StovepipeApp } from "./app.js";
import { ProjectAnalysisDecision, type StovepipePageModel } from "../entity/index.js";
afterEach(cleanup);
const model: StovepipePageModel = {
  kind: "request",
  key: "/repo%2Fmain/request/7?",
  queue: "repo/main",
  requestId: "7",
  queues: [{ name: "repo/main", href: "/repo%2Fmain" }],
  queueHref: "/repo%2Fmain",
  latestHref: "/repo%2Fmain",
  showLatestLink: false,
  loadedAtMs: 1000,
  requestIssues: null,
  fixAttempts: null,
  issueProjects: null,
  projectIssues: null,
  projectStatus: {
    ok: true,
    data: {
      requestState: "processing",
      updatedAtMs: "1000",
      repositoryBreakageDegree: null,
      complete: false,
      pageSize: 50,
      pageSizeChoices: [25, 50, 100, 200].map(value => ({
        value, href: "/repo%2Fmain/request/7?projectPageSize=" + value,
      })),
      projects: [
        { project: "green-project", historyHref: "/project-history", projectType: "service", breakageDegree: 0, issuesHref: null },
        { project: "partial-breakage-project", historyHref: "/project-history", projectType: "future-type", breakageDegree: 0.25, issuesHref: "/project-issues" },
        { project: "broken-project", historyHref: "/project-history", projectType: "", breakageDegree: 1, issuesHref: "/project-issues" },
        { project: "unknown-project", historyHref: "/project-history", projectType: "", breakageDegree: null, issuesHref: null },
      ],
      firstHref: null,
      nextHref: "/repo%2Fmain/request/7?projects=opaque%2B%2F%3D",
    },
  },
  history: {
    ok: true,
    data: {
      request: {
        id: "7",
        href: "/repo%2Fmain/request/7",
        changeUri: "git://repo/sha",
        baseUri: "git://repo/base",
        state: "completed",
        updatedAtMs: "1000",
        acceptedAtMs: "100",
        outcomeReason: "all_targets_passed",
        projectCount: 51,
        brokenProjectCount: 2,
        projectAnalysisDecision: ProjectAnalysisDecision.UNKNOWN,
      },
      events: [
        {
          id: "e1",
          timestampMs: "100",
          kind: "requestState",
          label: "accepted",
          outcomeReason: "",
          details: [],
        },
      ],
    },
  },
};
it("keeps the shared brand and refresh control in the app header", () => {
  render(<WebNavigationProvider value={{ refresh: async () => undefined }}>
    <StovepipeApp model={model} />
  </WebNavigationProvider>);
  const header = screen.getByRole("banner");
  expect(within(header).getByRole("link", { name: "Stovepipe queue" })).toHaveAttribute("href", model.queueHref);
  const logo = within(header).getByRole("link", { name: "Stovepipe queue" }).querySelector("svg");
  expect(logo?.parentElement).toHaveAttribute("aria-hidden", "true");
  expect(within(header).queryByText("SP")).toBeNull();
  expect(within(header).getByText("Stovepipe")).toBeVisible();
  expect(within(header).getByRole("button", { name: "Enable auto-refresh" })).toBeVisible();
});

it("displays request summary data", () => {
  render(<StovepipeApp model={model} />);
  const status = screen.getByRole("region", { name: "Request status" });
  expect(within(status).getByText("completed")).toBeVisible();
  expect(within(status).getByText("git://repo/sha")).toBeVisible();
  expect(within(status).getByText("git://repo/base")).toBeVisible();
  expect(within(status).getByText("all_targets_passed")).toBeVisible();
  expect(within(status).getByText("2 of 51")).toBeVisible();
  expect(within(status).getByText("Accepted")).toBeVisible();
  expect(within(status).getByText("Updated")).toBeVisible();
  expect(within(status).getByText("Repository result")).toBeVisible();
  expect(within(status).getByText("No result recorded")).toBeVisible();
  const history = screen.getByText("accepted").closest("section")!;
  expect(history).not.toBeVisible();
});
it("shows a separate queue issues tab and retains successful issue data on refresh failure", () => {
  const issuesModel: StovepipePageModel = {
    ...model, kind: "issues", key: "/repo%2Fmain?view=issues", latestHref: "/repo%2Fmain?view=issues",
    issues: { ok: true, data: {
      issues: [{ taskId: "buildtest", unitId: "", firstSeenAtMs: "1000", requestId: "7", requestHref: "/repo%2Fmain/request/7", historyHref: "/history" }],
      nextHref: null,
    } },
  };
  const { rerender } = render(<StovepipeApp model={issuesModel} />);
  const navigation = screen.getByRole("navigation", { name: "Queue views" });
  expect(within(navigation).getByRole("link", { name: "Requests" })).toHaveAttribute("href", "/repo%2Fmain");
  expect(within(navigation).getByRole("link", { name: "Open issues" })).toHaveAttribute("aria-current", "page");
  expect(screen.getByText("Task-wide failure")).toBeVisible();
  rerender(<StovepipeApp model={{ ...issuesModel, loadedAtMs: 2000, issues: { ok: false, error: "Unable to load open issues." } }} />);
  expect(screen.getByRole("alert")).toHaveTextContent("Unable to load open issues");
  expect(screen.getByText("Task-wide failure")).toBeVisible();
});
it("retains issue data and auto-refresh when a cursor refresh fails on the first-page URL", () => {
  const issuesModel: StovepipePageModel = {
    ...model, kind: "issues", key: "/repo%2Fmain?view=issues&page=cursor",
    latestHref: "/repo%2Fmain?view=issues", showLatestLink: true,
    issues: { ok: true, data: {
      issues: [{ taskId: "buildtest", unitId: "", firstSeenAtMs: "1000", requestId: "7", requestHref: "/repo%2Fmain/request/7", historyHref: "/history" }],
      nextHref: null,
    } },
  };
  const navigation = { refresh: async () => undefined };
  const { rerender } = render(<WebNavigationProvider value={navigation}>
    <StovepipeApp model={issuesModel} />
  </WebNavigationProvider>);
  fireEvent.click(screen.getByRole("button", { name: /auto-refresh/i }));
  rerender(<WebNavigationProvider value={navigation}>
    <StovepipeApp model={{
      ...issuesModel, key: issuesModel.latestHref, showLatestLink: false,
      issues: { ok: false, error: "Unable to load open issues." },
    }} />
  </WebNavigationProvider>);
  expect(screen.getByText("Task-wide failure")).toBeVisible();
  expect(screen.getByRole("alert")).toHaveTextContent("Unable to load open issues");
  expect(screen.getByRole("button", { name: /auto-refresh/i })).toHaveAttribute("aria-pressed", "true");
  rerender(<WebNavigationProvider value={navigation}>
    <StovepipeApp model={{
      ...issuesModel, queue: "other", key: "/other?view=issues", latestHref: "/other?view=issues",
      issues: { ok: false, error: "Unable to load other issues." },
    }} />
  </WebNavigationProvider>);
  expect(screen.queryByText("Task-wide failure")).toBeNull();
  expect(screen.getByRole("button", { name: /auto-refresh/i })).toHaveAttribute("aria-pressed", "false");
});
it("links queue entries by request ID even when the change URI is missing", () => {
  if (!model.history.ok) throw new Error("No summary");
  render(
    <StovepipeApp model={{
      ...model,
      kind: "queue",
      requests: {
        ok: true,
        data: {
          requests: [{ ...model.history.data.request, changeUri: "" }],
          nextHref: null,
        },
      },
    }} />,
  );
  expect(screen.getByRole("link", { name: "7" })).toHaveAttribute(
    "href",
    "/repo%2Fmain/request/7",
  );
  expect(screen.getByText("Unknown URI")).toBeVisible();
});
it("retains the summary and history after a failed refresh", async () => {
  const { rerender } = render(<StovepipeApp model={model} />);
  rerender(
    <StovepipeApp model={{
      ...model,
      history: { ok: false, error: "History unavailable" },
      projectStatus: { ok: false, error: "Projects unavailable" },
    }} />,
  );
  expect(screen.getByText("git://repo/sha")).toBeVisible();
  expect(screen.getByText("all_targets_passed")).toBeVisible();
  expect(screen.getByText("2 of 51")).toBeVisible();
  expect(screen.getByText("accepted")).toBeInTheDocument();
  await waitFor(() => expect(screen.getAllByText("Showing the last successful result.")).toHaveLength(2));
  expect(screen.getByText("green-project")).toBeVisible();
  expect(within(screen.getByRole("region", { name: "Request status" }))
    .getByText("No result recorded")).toBeVisible();
});
it("discards previous results when the request changes", () => {
  const { rerender } = render(<StovepipeApp model={model} />);
  rerender(
    <StovepipeApp model={{
      ...model,
      key: "/repo%2Fmain/request/8?",
      requestId: "8",
      history: { ok: false, error: "History unavailable" },
      projectStatus: { ok: false, error: "Projects unavailable" },
    }} />,
  );
  expect(screen.getByRole("heading", { name: "Request 8" })).toBeVisible();
  expect(screen.queryByText("git://repo/sha")).toBeNull();
  expect(screen.queryByText("all_targets_passed")).toBeNull();
  expect(screen.queryByText("2 of 51")).toBeNull();
  expect(screen.queryByText("green-project")).toBeNull();
});

it("renders recorded project results, completion and shareable pagination", () => {
  render(<StovepipeApp model={model} />);
  const projects = screen.getByRole("region", { name: "Project Results" });
  const table = within(projects).getByRole("table", { name: "Recorded project results" });
  expect(within(table).queryByText(/Repository/)).toBeNull();
  expect(within(table).getByRole("columnheader", { name: "Project" })).toBeVisible();
  expect(within(table).getByRole("columnheader", { name: "Project type" })).toBeVisible();
  expect(within(table).getByText("service")).toBeVisible();
  expect(within(table).getAllByText("Unknown")).toHaveLength(2);
  expect(within(projects).getByText("Green")).toBeVisible();
  expect(within(table).getByRole("row", { name: "partial-breakage-project future-type Partial Breakage Show issues" })).toBeVisible();
  expect(within(projects).getByText("Breakage")).toBeVisible();
  expect(within(projects).getByText("No result recorded")).toBeVisible();
  expect(within(projects).queryByText(/%/)).toBeNull();
  expect(within(screen.getByRole("region", { name: "Request status" }))
    .getByText("2 of 51")).toBeVisible();
  expect(within(projects).getByText("Waiting for builds")).toBeVisible();
  const pager = within(projects).getByRole("navigation", { name: "Project pages (bottom)" });
  expect(within(projects).getAllByLabelText("Projects per page")).toHaveLength(1);
  expect(within(projects).queryByRole("navigation", { name: "Project pages (top)" })).toBeNull();
  expect(within(pager).getByRole("link", { name: /Next projects/ }))
    .toHaveAttribute("href", "/repo%2Fmain/request/7?projects=opaque%2B%2F%3D");
});

it.each(["projects=next", "projectPageSize=25"])("preserves the request summary and pager focus when loading %s", (query) => {
  if (!model.projectStatus.ok) throw new Error("No projects");
  const { rerender } = render(<StovepipeApp model={model} />);
  const next = within(screen.getByRole("navigation", { name: "Project pages (bottom)" }))
    .getByRole("link", { name: /Next projects/ });
  act(() => next.focus());
  rerender(<StovepipeApp model={{
    ...model,
    key: "/repo%2Fmain/request/7?" + query,
    projectStatus: { ok: true, data: {
      ...model.projectStatus.data,
      projects: [{ project: "next-project", historyHref: "/project-history", projectType: "", breakageDegree: 0, issuesHref: null }],
    } },
  }} />);
  expect(screen.getByText("git://repo/sha")).toBeVisible();
  expect(next).toHaveFocus();
  expect(screen.queryByText("green-project")).toBeNull();
  expect(screen.getByText("next-project")).toBeVisible();
});

it("does not show a previous project's page after a failed pagination load", () => {
  const { rerender } = render(<StovepipeApp model={model} />);
  rerender(<StovepipeApp model={{
    ...model, key: "/repo%2Fmain/request/7?projects=next",
    projectStatus: { ok: false, error: "Projects unavailable" },
  }} />);
  expect(screen.queryByText("green-project")).toBeNull();
  expect(screen.getByText("git://repo/sha")).toBeVisible();
});

it("shows complete empty results without inventing green or a continuation", () => {
  if (!model.projectStatus.ok) throw new Error("No projects");
  render(<StovepipeApp model={{
    ...model,
    projectStatus: { ok: true, data: {
      ...model.projectStatus.data, complete: true, projects: [], nextHref: null,
    } },
  }} />);
  expect(screen.getByText("Recording finished")).toBeVisible();
  expect(screen.getByText("No project results recorded on this page.")).toBeVisible();
  expect(screen.queryByRole("link", { name: /Next projects/ })).toBeNull();
  const table = screen.getByRole("table", { name: "Recorded project results" });
  expect(within(table).getAllByRole("row")).toHaveLength(1);
  expect(within(screen.getByRole("region", { name: "Request status" }))
    .getByText("No result recorded")).toBeVisible();
});

it("explains completed repository-wide breakage without project results", () => {
  if (!model.projectStatus.ok) throw new Error("No projects");
  render(<StovepipeApp model={{
    ...model,
    projectStatus: { ok: true, data: {
      ...model.projectStatus.data, repositoryBreakageDegree: 1, complete: true,
      projects: [], firstHref: null, nextHref: null,
    } },
  }} />);
  const results = screen.getByRole("region", { name: "Recorded project results" });
  expect(within(results).getByText("Repository-wide breakage recorded")).toBeVisible();
  expect(within(results).getByText("This request is fully broken at the repository level. No individual project results were recorded.")).toBeVisible();
  expect(within(results).queryByRole("table")).toBeNull();
  expect(screen.queryByText("No project results recorded on this page.")).toBeNull();
});

it.each([
  { complete: false, repositoryBreakageDegree: 1, firstHref: null, nextHref: null },
  { complete: true, repositoryBreakageDegree: null, firstHref: null, nextHref: null },
  { complete: true, repositoryBreakageDegree: 0, firstHref: null, nextHref: null },
  { complete: true, repositoryBreakageDegree: 1, firstHref: "/repo%2Fmain/request/7", nextHref: null },
  { complete: true, repositoryBreakageDegree: 1, firstHref: null, nextHref: "/repo%2Fmain/request/7?projects=next" },
])("does not infer repository-only breakage from an empty page: %j", (status) => {
  if (!model.projectStatus.ok) throw new Error("No projects");
  render(<StovepipeApp model={{
    ...model,
    projectStatus: { ok: true, data: { ...model.projectStatus.data, ...status, projects: [] } },
  }} />);
  expect(screen.queryByText("Repository-wide breakage recorded")).toBeNull();
  expect(screen.getByText("No project results recorded on this page.")).toBeVisible();
});

it.each([
  [0, "Green"],
  [0.25, "Partial Breakage"],
  [1, "Breakage"],
  [null, "No result recorded"],
] as const)("shows repository result %s above history as %s", (degree, label) => {
  if (!model.projectStatus.ok) throw new Error("No projects");
  render(<StovepipeApp model={{
    ...model,
    projectStatus: { ok: true, data: {
      ...model.projectStatus.data, repositoryBreakageDegree: degree,
    } },
  }} />);
  const status = screen.getByRole("region", { name: "Request status" });
  expect(within(status).getByText(label)).toBeVisible();
  expect(within(status).queryByText(/%/)).toBeNull();
});

it("shows repository and project results when history is unavailable", async () => {
  render(<StovepipeApp model={{
    ...model, history: { ok: false, error: "History unavailable" },
  }} />);
  expect(await screen.findByRole("alert")).toHaveTextContent("History unavailable");
  expect(within(screen.getByRole("region", { name: "Request status" }))
    .getByText("No result recorded")).toBeVisible();
  expect(screen.getByText("green-project")).toBeVisible();
  expect(screen.getByLabelText("Project result recording")).toHaveTextContent("Waiting for builds");
  expect(screen.getByLabelText("Project analysis enablement")).toHaveTextContent("Enablement unavailable");
});

it("shows history when repository and project results are unavailable", async () => {
  render(<StovepipeApp model={{
    ...model, key: "/repo%2Fmain/request/7?view=history", projectStatus: { ok: false, error: "Projects unavailable" },
  }} />);
  expect(await screen.findByRole("alert")).toHaveTextContent("Projects unavailable");
  expect(screen.getByText("accepted")).toBeInTheDocument();
  expect(screen.getByText("git://repo/sha")).toBeVisible();
  expect(screen.queryByText("Repository result")).toBeNull();
});


it.each([
  ["projects", "Project Results"],
  ["history", "History"],
  ["issues", "Build and Test Issues"],
  ["fix-attempts", "Fix Attempts"],
] as const)("renders the selected %s view", (view, label) => {
  render(<StovepipeApp model={{ ...model, key: "/repo%2Fmain/request/7?view=" + view }} />);
  const navigation = screen.getByRole("navigation", { name: "Request views" });
  expect(within(navigation).getByRole("link", { name: label })).toHaveAttribute("aria-current", "page");
  const section = screen.getByRole("region", { name: label });
  expect(section).toBeVisible();
});

it("renders fix milestone evidence, change links, and a shareable continuation", () => {
  const key = "/repo%2Fmain/request/7?view=fix-attempts&projects=another&fixes=old";
  const attemptPage = (viewModel: StovepipePageModel) => <WebNavigationProvider value={{
    Link: ({ href, children }) => <a href={href} data-host-link="true">{children}</a>,
  }}><StovepipeApp model={viewModel} /></WebNavigationProvider>;
  const { rerender } = render(attemptPage({ ...model, key, fixAttempts: { ok: true, data: {
    nextPageToken: "next+/=",
    attempts: [
      { executorId: "repair-a", fixId: "run/1", submittedAtMs: "1000", reportRecordedAtMs: null, availableAtMs: null, changeHref: null },
      { executorId: "repair-b", fixId: "run/1", submittedAtMs: "1000", reportRecordedAtMs: "2000", availableAtMs: null, changeHref: null },
      { executorId: "repair-b", fixId: "run/2", submittedAtMs: null, reportRecordedAtMs: null, availableAtMs: "3000", changeHref: "https://example.test/pull/1" },
    ],
  } } }));
  const table = screen.getByRole("table", { name: "Recorded fix attempts" });
  const submitted = within(table).getByRole("row", { name: /repair-a/u });
  const reported = within(table).getByRole("row", { name: /repair-b.*run\/1/u });
  const available = within(table).getByRole("row", { name: /repair-b.*run\/2/u });
  expect(within(submitted).getByText("Submitted", { exact: true })).toBeVisible();
  expect(within(reported).getByText("Report recorded", { exact: true })).toBeVisible();
  expect(within(available).getByText("Change available", { exact: true })).toBeVisible();
  expect(available.querySelectorAll("time")).toHaveLength(1);
  const change = within(available).getByRole("link", { name: "https://example.test/pull/1" });
  expect(change).toHaveAttribute("href", "https://example.test/pull/1");
  expect(change).not.toHaveAttribute("data-host-link");
  expect(within(reported).queryByRole("link")).toBeNull();
  expect(screen.getByRole("link", { name: "First fix attempts" })).toHaveAttribute("href", "/repo%2Fmain/request/7?view=fix-attempts&projects=another");
  const next = screen.getByRole("link", { name: "Next fix attempts →" });
  expect(next).toHaveAttribute("href", "/repo%2Fmain/request/7?view=fix-attempts&projects=another&fixes=next%2B%2F%3D");
  expect(next).toHaveAttribute("data-host-link", "true");
  rerender(attemptPage({ ...model, key: "/repo%2Fmain/request/7?view=fix-attempts", fixAttempts: { ok: true, data: { attempts: [], nextPageToken: "" } } }));
  expect(screen.getByText(/^No fix attempts recorded for this request/)).toBeVisible();
  expect(screen.queryByRole("table", { name: "Recorded fix attempts" })).toBeNull();
});

it("renders request issues and retains them on a same-page refresh failure", () => {
  const issuesPage: StovepipePageModel = { ...model, key: model.key + "view=issues", requestIssues: { ok: true, data: {
    status: "incomplete", issues: [], firstHref: null, nextHref: null,
  } } };
  const { rerender } = render(<StovepipeApp model={issuesPage} />);
  expect(screen.getByRole("status")).toHaveTextContent("Issue recording was abandoned");
  rerender(<StovepipeApp model={{ ...issuesPage, requestIssues: { ok: false, error: "Issues unavailable" } }} />);
  expect(screen.getByRole("alert")).toHaveTextContent("Issues unavailable");
  expect(screen.getByRole("status")).toHaveTextContent("Issue recording was abandoned");
});

it("shows retained issue history independently and retains only the same page on failure", () => {
  const historyModel: StovepipePageModel = {
    ...model, kind: "issue-history", key: "/repo%2Fmain?view=issue-history&task=test&unit=u",
    issueHistory: { ok: true, data: { taskId: "test", unitId: "u", firstHref: null, nextHref: "/next", events: [
      { taskId: "test", unitId: "u", historyHref: "/history", event: "reported", buildId: "build/7", timestampMs: "1000", firstSeenBuildId: "build/1", requestId: "7", requestHref: "/request/7?view=issues" },
    ] } },
  };
  const { rerender } = render(<StovepipeApp model={historyModel} />);
  expect(screen.getByRole("table", { name: "Issue history events" })).toHaveTextContent("build/7");
  expect(screen.queryByRole("navigation", { name: "Request views" })).toBeNull();
  expect(screen.queryByRole("navigation", { name: "Queue views" })).toBeNull();
  expect(screen.getByRole("navigation", { name: "Queues" })).toBeVisible();
  expect(screen.getByText("Retained events for one issue across requests.")).toBeVisible();
  rerender(<StovepipeApp model={{ ...historyModel, issueHistory: { ok: false, error: "History unavailable" } }} />);
  expect(screen.getByRole("alert")).toHaveTextContent("History unavailable");
  expect(screen.getByText("build/7")).toBeVisible();
  rerender(<StovepipeApp model={{ ...historyModel, key: historyModel.key + "&page=next", issueHistory: { ok: false, error: "Next history unavailable" } }} />);
  expect(screen.getByRole("alert")).toHaveTextContent("Next history unavailable");
  expect(screen.queryByText("build/7")).toBeNull();
});

it("shows the summary's saved decision in Project Results rather than request status", () => {
  if (model.kind !== "request" || !model.history.ok) throw new Error("Missing request fixture");
  const requestModel: StovepipePageModel = {
    ...model,
    history: { ok: true, data: {
      ...model.history.data,
      request: { ...model.history.data.request, projectAnalysisDecision: ProjectAnalysisDecision.DISABLED },
    } },
  };
  render(<StovepipeApp model={requestModel} />);
  const results = screen.getByRole("region", { name: "Project Results" });
  expect(within(results).getByLabelText("Project analysis enablement")).toHaveTextContent("Analysis disabled");
  expect(within(results).queryByLabelText("Project result recording")).toBeNull();
  expect(within(screen.getByRole("region", { name: "Request status" })).queryByText("Analysis disabled")).toBeNull();
});
