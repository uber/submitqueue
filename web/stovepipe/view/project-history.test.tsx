import { cleanup, fireEvent, render, screen, within } from "../../platform/test/rtl.js";
import { afterEach, expect, it, vi } from "vitest";
import type { StovepipePageModel } from "../entity/index.js";
import { StovepipeViewProvider } from "./view-sections.js";
import { StovepipeApp } from "./app.js";

afterEach(cleanup);

const model: Extract<StovepipePageModel, { kind: "project-history" }> = {
  kind: "project-history", key: "/repo%2Fmain?view=project-history&project=p",
  queue: "repo/main", queueHref: "/repo%2Fmain", queues: [{ name: "repo/main", href: "/repo%2Fmain" }],
  latestHref: "/repo%2Fmain", showLatestLink: false, loadedAtMs: 1700000000000,
  projectHistory: { ok: true, data: {
    project: "//services/checkout:api?x=1&y=2#unit", firstHref: null, nextHref: "/next",
    entries: ["project_fact", "baseline_unchanged", "repository_green", "future_source"].map((stateSource, i) => ({
      project: "p", historyHref: "/project-history", requestId: String(8 - i), requestHref: `/request/${8 - i}`, degree: i === 0 ? 1 : 0,
      timestampMs: String(1700000000000 + i), stateSource,
    })),
  } },
};

it("shows recorded outcomes and sources without reconstructing transitions or reordering observations", () => {
  render(<StovepipeApp model={model} />);
  expect(screen.getByText("//services/checkout:api?x=1&y=2#unit")).toBeVisible();
  const table = screen.getByRole("table", { name: "Project history observations" });
  const rows = within(table).getAllByRole("row").slice(1);
  expect(rows).toHaveLength(4);
  expect(rows[0]).toHaveTextContent("Breakage");
  expect(rows[1]).toHaveTextContent("Green");
  expect(table).toHaveTextContent("Project result");
  expect(table).toHaveTextContent("Unchanged from green baseline");
  expect(table).toHaveTextContent("Repository green");
  expect(table).toHaveTextContent("future_source");
  expect(within(rows[0]!).getByRole("link", { name: "8" })).toHaveAttribute("href", "/request/8");
  expect(screen.getByRole("link", { name: "Next observations →" })).toHaveAttribute("href", "/next");
  expect(screen.queryByRole("navigation", { name: "Queue views" })).toBeNull();
  expect(screen.queryByRole("navigation", { name: "Request views" })).toBeNull();
});

it.each([null, "/next"])("keeps pagination available on an empty observation page (%s)", nextHref => {
  if (!model.projectHistory.ok) throw new Error("Expected fixture data");
  render(<StovepipeApp model={{ ...model, projectHistory: { ok: true, data: {
    ...model.projectHistory.data, entries: [], firstHref: "/first", nextHref,
  } } }} />);
  expect(screen.getByText(/does not establish that projects were always healthy/)).toBeVisible();
  expect(screen.getByRole("link", { name: "First observations" })).toHaveAttribute("href", "/first");
  expect(Boolean(screen.queryByRole("link", { name: "Next observations →" }))).toBe(Boolean(nextHref));
});

it("retains only the same history page after a failed refresh", () => {
  const { rerender } = render(<StovepipeApp model={model} />);
  rerender(<StovepipeApp model={{ ...model, projectHistory: { ok: false, error: "History unavailable" } }} />);
  expect(screen.getByRole("alert")).toHaveTextContent("History unavailable");
  expect(screen.getByRole("table", { name: "Project history observations" })).toBeVisible();
  rerender(<StovepipeApp model={{ ...model, key: model.key + "&page=next", projectHistory: { ok: false, error: "Next history unavailable" } }} />);
  expect(screen.getByRole("alert")).toHaveTextContent("Next history unavailable");
  expect(screen.queryByRole("table", { name: "Project history observations" })).toBeNull();
});

const queueModel: Extract<StovepipePageModel, { kind: "queue-project-history" }> = {
  ...model, kind: "queue-project-history", key: "/repo%2Fmain?view=project-history",
  queues: [{ name: "repo/main", href: "/repo%2Fmain?view=project-history" }, { name: "other", href: "/other?view=project-history" }],
  projectHistory: { ok: true, data: {
    project: "", firstHref: null, nextHref: "/repo%2Fmain?view=project-history&page=next",
    entries: [
      { project: "//service:a?b=1#c", historyHref: "/history-a", requestId: "7", requestHref: "/request/7", degree: 1, timestampMs: "1700000000000", stateSource: "project_fact" },
      { project: "other", historyHref: "/history-b", requestId: "7", requestHref: "/request/7", degree: 0, timestampMs: "1700000000001", stateSource: "project_fact" },
    ],
  } },
};

it("shows queue-wide history in its own tab with a linked project for every observation", () => {
  render(<StovepipeApp model={queueModel} />);
  const navigation = screen.getByRole("navigation", { name: "Queue views" });
  expect(within(navigation).getByRole("link", { name: "Project history" })).toHaveAttribute("aria-current", "page");
  const table = screen.getByRole("table", { name: "Project history observations" });
  expect(within(table).getAllByRole("row")).toHaveLength(3);
  expect(within(table).getByRole("link", { name: "//service:a?b=1#c" })).toHaveAttribute("href", "/history-a");
  expect(within(table).getByRole("link", { name: "other" })).toHaveAttribute("href", "/history-b");
  expect(within(screen.getByRole("navigation", { name: "Queues" })).getByRole("link", { name: "other" })).toHaveAttribute("href", "/other?view=project-history");
});

it("switches between queue history and requests without a full-page navigation", async () => {
  const loadSection = vi.fn().mockResolvedValue({ requests: [], nextHref: null });
  const navigation = { search: "view=project-history", push: vi.fn(), loadSection };
  const { rerender } = render(<StovepipeViewProvider value={navigation}><StovepipeApp model={queueModel} /></StovepipeViewProvider>);
  fireEvent.click(within(screen.getByRole("navigation", { name: "Queue views" })).getByRole("link", { name: "Requests" }));
  expect(navigation.push).toHaveBeenCalledWith(queueModel.queueHref);
  rerender(<StovepipeViewProvider value={{ ...navigation, search: "" }}><StovepipeApp model={queueModel} /></StovepipeViewProvider>);
  expect(await screen.findByText("No retained requests on this queue.")).toBeVisible();
  expect(loadSection).toHaveBeenCalledWith("queue-requests", queueModel.queueHref, expect.any(AbortSignal));
});

it("retries a failed queue-history continuation without displaying the previous page", async () => {
  const loadSection = vi.fn().mockRejectedValueOnce(new Error("private details")).mockResolvedValueOnce({ project: "", entries: [], firstHref: queueModel.key, nextHref: "/repo%2Fmain?view=project-history&page=more" });
  const navigation = { search: "view=project-history", push: vi.fn(), loadSection };
  const { rerender } = render(<StovepipeViewProvider value={navigation}><StovepipeApp model={queueModel} /></StovepipeViewProvider>);
  rerender(<StovepipeViewProvider value={{ ...navigation, search: "view=project-history&page=next" }}><StovepipeApp model={queueModel} /></StovepipeViewProvider>);
  expect(await screen.findByRole("alert")).not.toHaveTextContent("private details");
  expect(screen.queryByRole("table", { name: "Project history observations" })).toBeNull();
  fireEvent.click(screen.getByRole("button", { name: "Retry" }));
  expect(await screen.findByText(/No retained project observations/)).toBeVisible();
  expect(screen.getByRole("link", { name: "Next observations →" })).toHaveAttribute("href", "/repo%2Fmain?view=project-history&page=more");
});
