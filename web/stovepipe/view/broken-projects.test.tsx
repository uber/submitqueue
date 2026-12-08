import { cleanup, fireEvent, render, screen, within } from "../../platform/test/rtl.js";
import { afterEach, expect, it, vi } from "vitest";
import type { StovepipePageModel } from "../entity/index.js";
import { StovepipeApp } from "./app.js";
import { StovepipeViewProvider } from "./view-sections.js";

afterEach(cleanup);

const project = {
  historyHref: "/project-history", project: "//services/checkout:api?x=1&y=2#unit", brokenSinceMs: "1700000000000",
  firstBrokenRequestId: "5", firstBrokenRequestHref: "/repo%2Fmain/request/5",
  requestId: "7", requestHref: "/repo%2Fmain/request/7",
};
const model: Extract<StovepipePageModel, { kind: "broken-projects" }> = {
  kind: "broken-projects", key: "/repo%2Fmain?view=broken-projects",
  queue: "repo/main", queueHref: "/repo%2Fmain",
  queues: [{ name: "repo/main", href: "/repo%2Fmain" }, { name: "other", href: "/other" }],
  latestHref: "/repo%2Fmain?view=broken-projects", showLatestLink: false, loadedAtMs: 1700000000000,
  brokenProjects: { ok: true, data: { projects: [project], firstHref: null, nextHref: "/repo%2Fmain?view=broken-projects&page=opaque" } },
};

it("shows recorded breakage, exact project names and request links in a separate queue tab", () => {
  render(<StovepipeApp model={model} />);
  const navigation = screen.getByRole("navigation", { name: "Queue views" });
  expect(within(navigation).getByRole("link", { name: "Broken projects" })).toHaveAttribute("aria-current", "page");
  expect(screen.getByRole("link", { name: "other" })).toHaveAttribute("href", "/other?view=broken-projects");
  const table = screen.getByRole("table", { name: "Broken projects" });
  expect(within(table).getByRole("link", { name: project.project })).toHaveAttribute("href", project.historyHref);
  expect(within(table).getByRole("link", { name: "5" })).toHaveAttribute("href", project.firstBrokenRequestHref);
  expect(within(table).getByRole("link", { name: "7" })).toHaveAttribute("href", project.requestHref);
  expect(screen.getByRole("link", { name: "Next projects →" })).toHaveAttribute("href", "/repo%2Fmain?view=broken-projects&page=opaque");
  expect(screen.queryByRole("link", { name: "First projects" })).toBeNull();
  expect(screen.getByText(/Tracking may lag/)).toBeVisible();
});

it.each([null, "/repo%2Fmain?view=broken-projects&page=next"])("preserves continuation on an empty page (%s)", nextHref => {
  render(<StovepipeApp model={{ ...model, brokenProjects: { ok: true, data: {
    projects: [], firstHref: model.latestHref, nextHref,
  } } }} />);
  expect(screen.getByRole("link", { name: "First projects" })).toHaveAttribute("href", model.latestHref);
  expect(screen.getByText(nextHref ? /More results are available/ : "No tracked broken projects on this page.")).toBeVisible();
  expect(screen.queryByRole("table", { name: "Broken projects" })).toBeNull();
  expect(Boolean(screen.queryByRole("link", { name: "Next projects →" }))).toBe(Boolean(nextHref));
  expect(screen.queryByText(/all projects are healthy/i)).toBeNull();
});

it("retains the current page on a failed refresh without claiming it is fresh", () => {
  const { rerender } = render(<StovepipeApp model={model} />);
  rerender(<StovepipeApp model={{ ...model, brokenProjects: { ok: false, error: "Unable to load broken projects." } }} />);
  expect(screen.getByRole("alert")).toHaveTextContent("Unable to load broken projects");
  expect(screen.getByRole("alert")).toHaveTextContent("Showing the last successful result");
  expect(screen.getByRole("table", { name: "Broken projects" })).toHaveTextContent(project.project);
});

it("switches to Requests without keeping the broken-project view selected", async () => {
  const loadSection = vi.fn().mockResolvedValue({ requests: [], nextHref: null });
  const navigation = { search: "view=broken-projects", push: vi.fn(), loadSection };
  const { rerender } = render(<StovepipeViewProvider value={navigation}><StovepipeApp model={model} /></StovepipeViewProvider>);
  fireEvent.click(screen.getByRole("link", { name: "Requests" }));
  expect(navigation.push).toHaveBeenCalledWith(model.queueHref);
  rerender(<StovepipeViewProvider value={{ ...navigation, search: "" }}><StovepipeApp model={model} /></StovepipeViewProvider>);
  expect(screen.getByRole("link", { name: "Requests" })).toHaveAttribute("aria-current", "page");
  expect(await screen.findByText("No retained requests on this queue.")).toBeVisible();
  expect(loadSection).toHaveBeenCalledWith("queue-requests", model.queueHref, expect.any(AbortSignal));
});

it("retries a failed continuation without showing rows from the previous cursor", async () => {
  const loadSection = vi.fn().mockRejectedValueOnce(new Error("private details")).mockResolvedValueOnce({
    projects: [{ ...project, project: "next-project" }], firstHref: model.latestHref, nextHref: null,
  });
  const navigation = { search: "view=broken-projects", push: vi.fn(), loadSection };
  const { rerender } = render(<StovepipeViewProvider value={navigation}><StovepipeApp model={model} /></StovepipeViewProvider>);
  rerender(<StovepipeViewProvider value={{ ...navigation, search: "view=broken-projects&page=opaque" }}>
    <StovepipeApp model={model} />
  </StovepipeViewProvider>);
  expect(await screen.findByRole("alert")).not.toHaveTextContent("private details");
  expect(screen.queryByRole("table", { name: "Broken projects" })).toBeNull();
  fireEvent.click(screen.getByRole("button", { name: "Retry" }));
  const table = await screen.findByRole("table", { name: "Broken projects" });
  expect(table).toHaveTextContent("next-project");
  expect(table).not.toHaveTextContent(project.project);
  expect(screen.queryByRole("link", { name: "Next projects →" })).toBeNull();
});
