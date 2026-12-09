import { cleanup, fireEvent, render, screen, within } from "../../platform/test/rtl.js";
import { afterEach, expect, it, vi } from "vitest";
import type { StovepipePageModel } from "../entity/index.js";
import { StovepipeApp } from "./app.js";
import { StovepipeViewProvider } from "./view-sections.js";

afterEach(cleanup);

const model: Extract<StovepipePageModel, { kind: "queue-issue-history" }> = {
  kind: "queue-issue-history", key: "/repo%2Fmain?view=issue-history", queue: "repo/main", queueHref: "/repo%2Fmain",
  queues: [{ name: "repo/main", href: "/repo%2Fmain?view=issue-history" }, { name: "other", href: "/other?view=issue-history" }],
  latestHref: "/repo%2Fmain?view=issue-history", showLatestLink: false, loadedAtMs: 1700000000000,
  issueHistory: { ok: true, data: { taskId: "", unitId: "", firstHref: null, nextHref: "/repo%2Fmain?view=issue-history&page=next", events: [
    { taskId: "test", unitId: "//pkg:unit?x=1#hash", historyHref: "/unit-history", event: "reported", buildId: "build/7", timestampMs: "1700000000000", firstSeenBuildId: "build/1", requestId: "7", requestHref: "/request/7" },
    { taskId: "build", unitId: "", historyHref: "/task-history", event: "reported", buildId: "build/7", timestampMs: "1700000000001", firstSeenBuildId: "build/1", requestId: "7", requestHref: "/request/7" },
  ] } },
};

it("adds issue history after the actionable queue views and links each issue to its own history", () => {
  render(<StovepipeApp model={model} />);
  const navigation = screen.getByRole("navigation", { name: "Queue views" });
  expect(within(navigation).getAllByRole("link").map(link => link.textContent)).toEqual(["Requests", "Open issues", "Broken projects", "All projects", "Project history", "Issue history"]);
  expect(within(navigation).getByRole("link", { name: "Issue history" })).toHaveAttribute("aria-current", "page");
  expect(screen.getByRole("link", { name: "other" })).toHaveAttribute("href", "/other?view=issue-history");
  const table = screen.getByRole("table", { name: "Issue history events" });
  expect(within(table).getAllByRole("row")).toHaveLength(3);
  expect(within(table).getByRole("link", { name: "//pkg:unit?x=1#hash" })).toHaveAttribute("href", "/unit-history");
  expect(within(table).getByRole("link", { name: "Task-wide failure" })).toHaveAttribute("href", "/task-history");
  expect(within(table).getAllByText("Reported")).toHaveLength(2);
});

it.each([null, "/repo%2Fmain?view=issue-history&page=more"])("keeps the pager available on an empty history batch (%s)", nextHref => {
  render(<StovepipeApp model={{ ...model, issueHistory: { ok: true, data: {
    taskId: "", unitId: "", events: [], firstHref: model.latestHref, nextHref,
  } } }} />);
  expect(screen.getByText(/does not establish that no issues occurred/)).toBeVisible();
  expect(screen.getByRole("link", { name: "First events" })).toHaveAttribute("href", model.latestHref);
  expect(Boolean(screen.queryByRole("link", { name: "Next events →" }))).toBe(Boolean(nextHref));
});

it("switches between issue history and requests without a full navigation", async () => {
  const loadSection = vi.fn().mockResolvedValue({ requests: [], nextHref: null });
  const navigation = { search: "view=issue-history", push: vi.fn(), loadSection };
  const { rerender } = render(<StovepipeViewProvider value={navigation}><StovepipeApp model={model} /></StovepipeViewProvider>);
  fireEvent.click(within(screen.getByRole("navigation", { name: "Queue views" })).getByRole("link", { name: "Requests" }));
  expect(navigation.push).toHaveBeenCalledWith(model.queueHref);
  rerender(<StovepipeViewProvider value={{ ...navigation, search: "" }}><StovepipeApp model={model} /></StovepipeViewProvider>);
  expect(await screen.findByText("No retained requests on this queue.")).toBeVisible();
  expect(loadSection).toHaveBeenCalledWith("queue-requests", model.queueHref, expect.any(AbortSignal));
});

it("retries a failed continuation without showing events from the previous page", async () => {
  const loadSection = vi.fn().mockRejectedValueOnce(new Error("private details")).mockResolvedValueOnce({ taskId: "", unitId: "", events: [], firstHref: model.latestHref, nextHref: "/repo%2Fmain?view=issue-history&page=more" });
  const navigation = { search: "view=issue-history", push: vi.fn(), loadSection };
  const { rerender } = render(<StovepipeViewProvider value={navigation}><StovepipeApp model={model} /></StovepipeViewProvider>);
  rerender(<StovepipeViewProvider value={{ ...navigation, search: "view=issue-history&page=next" }}><StovepipeApp model={model} /></StovepipeViewProvider>);
  expect(await screen.findByRole("alert")).not.toHaveTextContent("private details");
  expect(screen.queryByRole("table", { name: "Issue history events" })).toBeNull();
  fireEvent.click(screen.getByRole("button", { name: "Retry" }));
  expect(await screen.findByText(/No retained issue events/)).toBeVisible();
  expect(screen.getByRole("link", { name: "Next events →" })).toHaveAttribute("href", "/repo%2Fmain?view=issue-history&page=more");
});
