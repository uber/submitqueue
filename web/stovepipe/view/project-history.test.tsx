import { cleanup, render, screen, within } from "../../platform/test/rtl.js";
import { afterEach, expect, it } from "vitest";
import type { StovepipePageModel } from "../entity/index.js";
import { StovepipeApp } from "./app.js";

afterEach(cleanup);

const model: Extract<StovepipePageModel, { kind: "project-history" }> = {
  kind: "project-history", key: "/repo%2Fmain?view=project-history&project=p",
  queue: "repo/main", queueHref: "/repo%2Fmain", queues: [{ name: "repo/main", href: "/repo%2Fmain" }],
  latestHref: "/repo%2Fmain", showLatestLink: false, loadedAtMs: 1700000000000,
  projectHistory: { ok: true, data: {
    project: "//services/checkout:api?x=1&y=2#unit", firstHref: null, nextHref: "/next",
    entries: ["project_fact", "baseline_unchanged", "repository_green", "future_source"].map((stateSource, i) => ({
      requestId: String(8 - i), requestHref: `/request/${8 - i}`, degree: i === 0 ? 1 : 0,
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
  expect(screen.getByText(/does not establish that the project was always healthy/)).toBeVisible();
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
