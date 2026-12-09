import { act, cleanup, fireEvent, render, screen, waitFor, within } from "../../platform/test/rtl.js";
import { afterEach, expect, it, vi } from "vitest";
import { OpenIssuePagesProvider, OpenIssues, RequestIssues, IssueHistory } from "./issues.js";
import type { OpenIssueModel } from "../entity/index.js";

afterEach(cleanup);

const taskWide: OpenIssueModel = {
  taskId: "buildtest", unitId: "", firstSeenAtMs: "1000",
  requestId: "7", requestHref: "/queue/request/7", historyHref: "/history",
};
const target = { ...taskWide, unitId: "//pkg:go_default_test" };

it("groups units under their task and distinguishes task-wide failures", () => {
  render(<OpenIssues initial={{ issues: [taskWide, target, { ...taskWide, taskId: "expensive" }], nextHref: null }} />);
  expect(screen.getAllByRole("heading", { level: 2 }).map(node => node.textContent)).toEqual(["buildtest", "expensive"]);
  const rows = within(screen.getByRole("table", { name: "Issues for buildtest" })).getAllByRole("row");
  expect(rows[1]).toHaveTextContent("Task-wide failure");
  expect(rows[2]).toHaveTextContent("//pkg:go_default_test");
  expect(within(rows[2]!).getByRole("link", { name: "7" })).toHaveAttribute("href", "/queue/request/7");
  expect(within(rows[1]!).getByRole("link", { name: "View history" })).toHaveAttribute("href", "/history");
  expect(screen.getByRole("status")).toHaveTextContent("3 issues loaded");
});

it("keeps an empty batch with a continuation distinct from an exhausted empty list", () => {
  const { rerender } = render(<OpenIssues initial={{ issues: [], nextHref: "/queue?view=issues&page=cursor" }} />);
  expect(screen.getByText("No matching issues in this batch. More results are available.")).toBeVisible();
  expect(screen.getByRole("link", { name: "Load more" })).toHaveAttribute("href", "/queue?view=issues&page=cursor");
  expect(screen.queryByText("No tracked open issues.")).toBeNull();
  rerender(<OpenIssues initial={{ issues: [], nextHref: null }} />);
  expect(screen.getByText("No tracked open issues.")).toBeVisible();
  expect(screen.queryByRole("link", { name: "Load more" })).toBeNull();
});

it("appends pages into the same task group and deduplicates task/unit identities", async () => {
  const loadPage = vi.fn().mockResolvedValue({
    issues: [taskWide, target, { ...taskWide, taskId: "expensive" }], nextHref: null,
  });
  render(<OpenIssuePagesProvider loadPage={loadPage}>
    <OpenIssues initial={{ issues: [taskWide], nextHref: "/next" }} />
  </OpenIssuePagesProvider>);
  fireEvent.click(screen.getByRole("button", { name: "Load more" }));
  await waitFor(() => expect(screen.getByRole("status")).toHaveTextContent("3 issues loaded"));
  expect(screen.getAllByRole("heading", { name: "buildtest" })).toHaveLength(1);
  expect(screen.getAllByRole("table")).toHaveLength(2);
  expect(loadPage).toHaveBeenCalledWith("/next", expect.any(AbortSignal));
});

it("continues through empty batches without hiding or repeating a task group", async () => {
  const loadPage = vi.fn()
    .mockResolvedValueOnce({ issues: [], nextHref: "/last" })
    .mockResolvedValueOnce({ issues: [target], nextHref: null });
  render(<OpenIssuePagesProvider loadPage={loadPage}>
    <OpenIssues initial={{ issues: [], nextHref: "/next" }} />
  </OpenIssuePagesProvider>);
  fireEvent.click(screen.getByRole("button", { name: "Load more" }));
  await waitFor(() => expect(loadPage).toHaveBeenCalledTimes(1));
  await waitFor(() => expect(screen.getByRole("button", { name: "Load more" })).not.toBeDisabled());
  fireEvent.click(screen.getByRole("button", { name: "Load more" }));
  await waitFor(() => expect(screen.getByText(target.unitId)).toBeVisible());
  expect(loadPage.mock.calls.map(call => call[0])).toEqual(["/next", "/last"]);
});

it("retains displayed rows on a page error and retries the same cursor", async () => {
  const loadPage = vi.fn().mockRejectedValueOnce(new Error("private upstream failure"))
    .mockResolvedValueOnce({ issues: [target], nextHref: null });
  render(<OpenIssuePagesProvider loadPage={loadPage}>
    <OpenIssues initial={{ issues: [taskWide], nextHref: "/next" }} />
  </OpenIssuePagesProvider>);
  fireEvent.click(screen.getByRole("button", { name: "Load more" }));
  await waitFor(() => expect(screen.getByRole("alert")).toHaveTextContent("Could not load more issues"));
  expect(screen.getByText("Task-wide failure")).toBeVisible();
  expect(screen.queryByText("private upstream failure")).toBeNull();
  fireEvent.click(screen.getByRole("button", { name: "Retry loading issues" }));
  await waitFor(() => expect(screen.getByText(target.unitId)).toBeVisible());
  expect(loadPage.mock.calls.map(call => call[0])).toEqual(["/next", "/next"]);
  expect(screen.queryByRole("alert")).toBeNull();
});

it("replaces all loaded pages on a successful refresh and rejects a late old response", async () => {
  let resolve!: (value: { issues: OpenIssueModel[]; nextHref: null }) => void;
  const loadPage = vi.fn().mockImplementation(() => new Promise(done => {
    resolve = done;
  }));
  const { rerender } = render(<OpenIssuePagesProvider loadPage={loadPage}>
    <OpenIssues initial={{ issues: [taskWide], nextHref: "/old-page" }} />
  </OpenIssuePagesProvider>);
  fireEvent.click(screen.getByRole("button", { name: "Load more" }));
  expect(screen.getByRole("status")).toHaveTextContent("Loading more issues");
  const signal = loadPage.mock.calls[0]![1] as AbortSignal;
  rerender(<OpenIssuePagesProvider loadPage={loadPage}>
    <OpenIssues initial={{ issues: [{ ...target, taskId: "new-task" }], nextHref: null }} />
  </OpenIssuePagesProvider>);
  expect(signal.aborted).toBe(true);
  await act(async () => resolve({ issues: [taskWide], nextHref: null }));
  expect(screen.getByRole("heading", { name: "new-task" })).toBeVisible();
  expect(screen.queryByRole("heading", { name: "buildtest" })).toBeNull();
  expect(screen.getByRole("status")).toHaveTextContent("1 issue loaded");
});

it("keeps loaded pages until the refreshed empty result is explicitly selected", async () => {
  const loadPage = vi.fn().mockResolvedValue({ issues: [target], nextHref: null });
  const { rerender } = render(<OpenIssuePagesProvider loadPage={loadPage}>
    <OpenIssues initial={{ issues: [taskWide], nextHref: "/next" }} />
  </OpenIssuePagesProvider>);
  fireEvent.click(screen.getByRole("button", { name: "Load more" }));
  await waitFor(() => expect(screen.getByRole("status")).toHaveTextContent("2 issues loaded"));
  rerender(<OpenIssuePagesProvider loadPage={loadPage}>
    <OpenIssues initial={{ issues: [], nextHref: null }} />
  </OpenIssuePagesProvider>);
  expect(screen.getByRole("heading", { name: "buildtest" })).toBeVisible();
  expect(screen.getByRole("status")).toHaveTextContent("2 issues loaded");
  expect(screen.queryByText("No tracked open issues.")).toBeNull();
  fireEvent.click(screen.getByRole("button", { name: "Show latest issues" }));
  expect(screen.getByText("No tracked open issues.")).toBeVisible();
  expect(screen.queryByRole("heading", { name: "buildtest" })).toBeNull();
  expect(screen.getByRole("status")).toHaveTextContent("0 issues loaded");
  expect(screen.queryByRole("button", { name: "Show latest issues" })).toBeNull();
});

it("selects the newest refreshed result and restarts its continuation", async () => {
  const latest = { ...target, taskId: "latest-task" };
  const loadPage = vi.fn()
    .mockResolvedValueOnce({ issues: [target], nextHref: null })
    .mockResolvedValueOnce({ issues: [{ ...latest, unitId: "//pkg:another_test" }], nextHref: null });
  const { rerender } = render(<OpenIssuePagesProvider loadPage={loadPage}>
    <OpenIssues initial={{ issues: [taskWide], nextHref: "/old-next" }} />
  </OpenIssuePagesProvider>);
  fireEvent.click(screen.getByRole("button", { name: "Load more" }));
  await waitFor(() => expect(screen.getByRole("status")).toHaveTextContent("2 issues loaded"));
  rerender(<OpenIssuePagesProvider loadPage={loadPage}>
    <OpenIssues initial={{ issues: [{ ...target, taskId: "intermediate-task" }], nextHref: "/intermediate-next" }} />
  </OpenIssuePagesProvider>);
  rerender(<OpenIssuePagesProvider loadPage={loadPage}>
    <OpenIssues initial={{ issues: [latest], nextHref: "/latest-next" }} />
  </OpenIssuePagesProvider>);
  expect(screen.getByRole("heading", { name: "buildtest" })).toBeVisible();
  expect(screen.queryByRole("heading", { name: "latest-task" })).toBeNull();
  fireEvent.click(screen.getByRole("button", { name: "Show latest issues" }));
  expect(screen.getByRole("heading", { name: "latest-task" })).toBeVisible();
  expect(screen.queryByRole("heading", { name: "buildtest" })).toBeNull();
  expect(screen.queryByRole("heading", { name: "intermediate-task" })).toBeNull();
  fireEvent.click(screen.getByRole("button", { name: "Load more" }));
  await waitFor(() => expect(screen.getByRole("status")).toHaveTextContent("2 issues loaded"));
  expect(loadPage.mock.calls.map(call => call[0])).toEqual(["/old-next", "/latest-next"]);
});

it.each([false, true])("handles a pending continuation when a refresh is offered, apply=%s", async apply => {
  let finish!: (page: { issues: OpenIssueModel[]; nextHref: null }) => void;
  const loadPage = vi.fn()
    .mockResolvedValueOnce({ issues: [target], nextHref: "/last" })
    .mockImplementationOnce(() => new Promise(resolve => { finish = resolve; }));
  const { rerender } = render(<OpenIssuePagesProvider loadPage={loadPage}>
    <OpenIssues initial={{ issues: [taskWide], nextHref: "/next" }} />
  </OpenIssuePagesProvider>);
  fireEvent.click(screen.getByRole("button", { name: "Load more" }));
  await waitFor(() => expect(screen.getByRole("status")).toHaveTextContent("2 issues loaded"));
  fireEvent.click(screen.getByRole("button", { name: "Load more" }));
  const signal = loadPage.mock.calls[1]![1] as AbortSignal;
  rerender(<OpenIssuePagesProvider loadPage={loadPage}>
    <OpenIssues initial={{ issues: [{ ...target, taskId: "fresh-task" }], nextHref: null }} />
  </OpenIssuePagesProvider>);
  expect(signal.aborted).toBe(false);
  expect(screen.getByRole("status")).toHaveTextContent("Loading more issues");
  if (apply) fireEvent.click(screen.getByRole("button", { name: "Show latest issues" }));
  await act(async () => finish({ issues: [{ ...taskWide, taskId: "late-task" }], nextHref: null }));
  if (apply) {
    expect(signal.aborted).toBe(true);
    expect(screen.getByRole("heading", { name: "fresh-task" })).toBeVisible();
    expect(screen.queryByRole("heading", { name: "late-task" })).toBeNull();
    expect(screen.getByRole("status")).toHaveTextContent("1 issue loaded");
  } else {
    expect(screen.getByRole("heading", { name: "late-task" })).toBeVisible();
    expect(screen.queryByRole("heading", { name: "fresh-task" })).toBeNull();
    expect(screen.getByRole("status")).toHaveTextContent("3 issues loaded");
    expect(screen.getByRole("button", { name: "Show latest issues" })).toBeVisible();
  }
});

it("does not loop when a continuation repeats", async () => {
  const loadPage = vi.fn().mockResolvedValue({ issues: [target], nextHref: "/next" });
  render(<OpenIssuePagesProvider loadPage={loadPage}>
    <OpenIssues initial={{ issues: [taskWide], nextHref: "/next" }} />
  </OpenIssuePagesProvider>);
  fireEvent.click(screen.getByRole("button", { name: "Load more" }));
  await waitFor(() => expect(screen.getByRole("alert")).toBeVisible());
  expect(screen.getByRole("status")).toHaveTextContent("1 issue loaded");
  expect(loadPage).toHaveBeenCalledOnce();
});

it("groups request updates into opened, reported and closed without hiding unknown kinds", () => {
  render(<RequestIssues model={{ status: "complete", firstHref: null, nextHref: "/next", issues: [
    { taskId: "buildtest", unitId: "//pkg:new", kind: "open", buildId: "build/7", firstSeenBuildId: "build/7", projectsHref: "/projects", historyHref: "/history" },
    { taskId: "buildtest", unitId: "//pkg:existing", kind: "reported", buildId: "build/7", firstSeenBuildId: "build/1", projectsHref: "/projects", historyHref: "/history" },
    { taskId: "entrypoint", unitId: "", kind: "closed", buildId: "build/7", firstSeenBuildId: "build/2", projectsHref: null, historyHref: "/history" },
    { taskId: "future", unitId: "//pkg:unknown", kind: "future", buildId: "", firstSeenBuildId: "", projectsHref: null, historyHref: "/history" },
  ] }} />);
  expect(screen.getByRole("table", { name: "Opened Issues" })).toHaveTextContent("//pkg:new");
  expect(screen.getByRole("table", { name: "Reported Issues" })).toHaveTextContent("//pkg:existing");
  expect(screen.getByRole("table", { name: "Closed Issues" })).toHaveTextContent("Task-wide failure");
  expect(within(screen.getByRole("table", { name: "Closed Issues" })).getByRole("link", { name: "View history" })).toHaveAttribute("href", "/history");
  expect(screen.getByRole("table", { name: "Other Issues" })).toHaveTextContent("//pkg:unknown");
  expect(screen.getByRole("link", { name: "Next issues →" })).toHaveAttribute("href", "/next");
});

it.each([
  ["in_progress", "Issue recording in progress"],
  ["incomplete", "Issue recording was abandoned"],
  ["unavailable", "Issue results are not available"],
  ["complete", "Issue recording complete"],
  ["future", "Issue recording status is unknown"],
])("distinguishes an empty request page with status %s", (status, message) => {
  render(<RequestIssues model={{ status, firstHref: "/first", nextHref: null, issues: [] }} />);
  expect(screen.getByRole("status")).toHaveTextContent(message);
  expect(screen.getByText("No opened issues on this page.")).toBeVisible();
  expect(screen.getByRole("link", { name: "First issues" })).toHaveAttribute("href", "/first");
});

it.each([false, true])("distinguishes incomplete attribution from an empty completed project list (%s)", complete => {
  render(<RequestIssues model={{ status: "complete", firstHref: null, nextHref: null, issues: [
    { taskId: "test", unitId: "unit", kind: "open", buildId: "build/7", firstSeenBuildId: "build/7", projectsHref: "/projects", historyHref: "/history" },
  ] }} projects={{ taskId: "test", unitId: "unit", key: "selection", closeHref: "/issues", result: { ok: true, data: {
    projects: [], complete, firstHref: null, nextHref: null,
  } } }} />);
  expect(screen.getByText(complete ? "No affected projects recorded for this issue." : "Project attribution is not available yet or did not complete.")).toBeVisible();
  expect(screen.getByRole("link", { name: "Hide projects" })).toHaveAttribute("href", "/issues");
});

it("shows paginated affected projects and keeps the collapse action on failure", () => {
  const model = { status: "complete", firstHref: null, nextHref: null, issues: [
    { taskId: "test", unitId: "unit", kind: "reported", buildId: "build/7", firstSeenBuildId: "build/7", projectsHref: "/projects", historyHref: "/history" },
  ] };
  const selection = { taskId: "test", unitId: "unit", key: "selection", closeHref: "/issues" };
  const { rerender } = render(<RequestIssues model={model} projects={{ ...selection, result: { ok: true, data: {
    projects: ["project-1"], complete: true, firstHref: "/first", nextHref: "/next",
  } } }} />);
  expect(screen.getByRole("listitem")).toHaveTextContent("project-1");
  expect(screen.getByRole("link", { name: "More affected projects →" })).toHaveAttribute("href", "/next");
  rerender(<RequestIssues model={model} projects={{ ...selection, key: "next-page", result: { ok: false, error: "Projects unavailable" } }} />);
  expect(screen.queryByText("project-1")).toBeNull();
  expect(screen.getByRole("alert")).toHaveTextContent("Projects unavailable");
  expect(screen.getByRole("link", { name: "Hide projects" })).toHaveAttribute("href", "/issues");
});

it("shows openings, repeat reports, closures and future events with provenance", () => {
  render(<IssueHistory model={{ taskId: "test", unitId: "//pkg:unit", firstHref: "/first", nextHref: "/next", events:
    ["open", "reported", "closed", "open", "future"].map((event, index) => ({
      taskId: "test", unitId: "//pkg:unit", historyHref: "/history", event, buildId: `build/${index}`, timestampMs: "1000", firstSeenBuildId: index ? "build/0" : "",
      requestId: index ? "7" : "", requestHref: index ? "/request/7?view=issues" : null,
    })),
  }} />);
  const table = screen.getByRole("table", { name: "Issue history events" });
  const rows = within(table).getAllByRole("row");
  expect(rows).toHaveLength(6);
  expect(rows[1]).toHaveTextContent("Opened");
  expect(rows[1]).toHaveTextContent("Unknown");
  expect(rows[1]).toHaveTextContent("Not retained");
  expect(rows[2]).toHaveTextContent("Reported");
  expect(within(rows[2]!).getByRole("link", { name: "7" })).toHaveAttribute("href", "/request/7?view=issues");
  expect(rows[3]).toHaveTextContent("Closed");
  expect(rows[4]).toHaveTextContent("Opened");
  expect(rows[5]).toHaveTextContent("future");
  expect(screen.getByRole("link", { name: "First events" })).toHaveAttribute("href", "/first");
  expect(screen.getByRole("link", { name: "Next events →" })).toHaveAttribute("href", "/next");
  expect(screen.getByText(/Older history may be incomplete/)).toBeVisible();
});

it("does not mistake empty retained task-wide history for absence of an issue", () => {
  render(<IssueHistory model={{ taskId: "test", unitId: "", firstHref: null, nextHref: null, events: [] }} />);
  expect(screen.getByText("Task-wide failure")).toBeVisible();
  expect(screen.getByText(/This does not establish that the issue never existed/)).toBeVisible();
  expect(screen.queryByRole("table")).toBeNull();
  expect(screen.queryByRole("link")).toBeNull();
});
