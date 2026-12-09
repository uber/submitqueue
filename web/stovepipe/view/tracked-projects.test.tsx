import { cleanup, fireEvent, render, screen, within } from "../../platform/test/rtl.js";
import { afterEach, expect, it, vi } from "vitest";
import type { StovepipePageModel } from "../entity/index.js";
import { StovepipeApp } from "./app.js";
import { StovepipeViewProvider } from "./view-sections.js";

afterEach(cleanup);

const model: Extract<StovepipePageModel, { kind: "projects" }> = {
  kind: "projects", key: "/repo%2Fmain?view=projects", queue: "repo/main", queueHref: "/repo%2Fmain",
  queues: [{ name: "repo/main", href: "/repo%2Fmain?view=projects" }, { name: "other", href: "/other?view=projects" }],
  latestHref: "/repo%2Fmain?view=projects", showLatestLink: false, loadedAtMs: 1700000000000,
  projects: { ok: true, data: { projects: [
    { project: "green", degree: 0, historyHref: "/green-history", requestId: "7", requestHref: "/request/7" },
    { project: "broken", degree: 1, historyHref: "/broken-history", requestId: "8", requestHref: "/request/8" },
  ], firstHref: null, nextHref: "/repo%2Fmain?view=projects&page=next" } },
};

it("prioritizes request, issue, and breakage tabs and links both green and broken projects to history", () => {
  render(<StovepipeApp model={model} />);
  const nav = screen.getByRole("navigation", { name: "Queue views" });
  expect(within(nav).getAllByRole("link").map(link => link.textContent)).toEqual(["Requests", "Open issues", "Broken projects", "All projects", "Project history", "Issue history"]);
  expect(within(nav).getByRole("link", { name: "All projects" })).toHaveAttribute("aria-current", "page");
  const table = screen.getByRole("table", { name: "All projects" });
  expect(within(table).getByRole("link", { name: "green" })).toHaveAttribute("href", "/green-history");
  expect(within(table).getByRole("link", { name: "broken" })).toHaveAttribute("href", "/broken-history");
  expect(table).toHaveTextContent("Green");
  expect(table).toHaveTextContent("Breakage");
  expect(within(table).getByRole("link", { name: "7" })).toHaveAttribute("href", "/request/7");
  expect(screen.getByRole("link", { name: "other" })).toHaveAttribute("href", "/other?view=projects");
});

it("keeps empty pages distinct from a healthy repository", () => {
  render(<StovepipeApp model={{ ...model, projects: { ok: true, data: { projects: [], firstHref: model.latestHref, nextHref: null } } }} />);
  expect(screen.getByText("No tracked projects on this page.")).toBeVisible();
  expect(screen.getByRole("link", { name: "First projects" })).toHaveAttribute("href", model.latestHref);
  expect(screen.queryByRole("table", { name: "All projects" })).toBeNull();
});

it("retries a failed continuation without retaining projects from the previous page", async () => {
  const loadSection = vi.fn().mockRejectedValueOnce(new Error("private details")).mockResolvedValueOnce({ projects: [], firstHref: model.latestHref, nextHref: null });
  const navigation = { search: "view=projects", push: vi.fn(), loadSection };
  const { rerender } = render(<StovepipeViewProvider value={navigation}><StovepipeApp model={model} /></StovepipeViewProvider>);
  rerender(<StovepipeViewProvider value={{ ...navigation, search: "view=projects&page=next" }}><StovepipeApp model={model} /></StovepipeViewProvider>);
  expect(await screen.findByRole("alert")).not.toHaveTextContent("private details");
  expect(screen.queryByRole("table", { name: "All projects" })).toBeNull();
  fireEvent.click(screen.getByRole("button", { name: "Retry" }));
  expect(await screen.findByText("No tracked projects on this page.")).toBeVisible();
});
