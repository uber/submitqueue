import { act, fireEvent, render, screen, within } from "../../platform/test/rtl.js";
import { describe, expect, it, vi } from "vitest";
import { useState } from "react";
import { flushSync } from "react-dom";
import { Code, ConnectError } from "@connectrpc/connect";
import type { SubmitQueuePageModel } from "../entity/index.js";
import { WebNavigationProvider } from "@submitqueue/web-platform";
import { SubmitQueueApp } from "./app.js";
import { SubmitQueuePage, SubmitQueueShell, SubmitQueueStatePage } from "./pages.js";
import { createSubmitQueueWeb } from "../module.js";
import { createFakeGatewayReader, gatewayHistoryFixture, gatewayRequestFixture } from "../extension/gateway/mock/index.js";
import { WebPaths } from "../core/paths.js";
import { webErrorForGatewayCode } from "../controller/error.js";

const sha = "0123456789abcdef0123456789abcdef01234567";
const uri = `github://github.com/uber/submitqueue/pull/123/${sha}`;
const gateway = createFakeGatewayReader({
  requests: [gatewayRequestFixture({ sqid: "12", changeUris: [uri] })],
  history: [gatewayHistoryFixture()],
});
const web = createSubmitQueueWeb({
  gateway, paths: new WebPaths({ basePath: "/sq" }),
});

describe("default reusable application views", () => {
  it("renders shared chrome with host-supplied branding, environment, and footer", () => {
    render(<SubmitQueueShell homeHref="/sq" brand="My queue host" environmentLabel="Staging" footer="Company footer">
      <main>Host content</main>
    </SubmitQueueShell>);
    expect(screen.getByRole("link", { name: "SubmitQueue queues" }).getAttribute("href")).toBe("/sq");
    expect(screen.getByText("My queue host")).toBeTruthy();
    expect(screen.getByText("Staging")).toBeTruthy();
    expect(screen.getByText("Company footer")).toBeTruthy();
    expect(screen.getByRole("main").textContent).toBe("Host content");
  });

  it.each([
    { path: "/sq", heading: "Queues", breadcrumb: false },
    { path: "/sq/queue/demo-queue", heading: "demo-queue", breadcrumb: true },
    { path: "/sq/queue/demo-queue/request/12", heading: "12", breadcrumb: true },
    { path: "/sq/queue/demo-queue/change/github/github.com/uber/submitqueue/pull/123", heading: "PR #123", breadcrumb: true },
  ])("renders a complete page at $path without Next.js", async ({ path, heading, breadcrumb }) => {
    const result = await web.handle({ path, search: {} });
    if (result.kind !== "render") {
      throw new Error("Expected a rendered page");
    }
    const refresh = vi.fn(async () => undefined);
    render(<WebNavigationProvider value={{ refresh }}><SubmitQueueApp model={result.model} /></WebNavigationProvider>);
    expect(screen.getByRole("heading", { name: heading })).toBeTruthy();
    expect(screen.getByRole("button", { name: /auto-refresh/i })).toHaveAttribute("aria-pressed", "false");
    const appHeader = screen.getByRole("link", { name: "SubmitQueue queues" }).closest("header")!;
    expect(within(appHeader).getByRole("button", { name: /auto-refresh/i })).toBeTruthy();
    expect(within(screen.getByRole("main")).queryByRole("button", { name: /auto-refresh/i })).toBeNull();
    expect(refresh).not.toHaveBeenCalled();
    if (result.model.kind === "queue") {
      expect(screen.getByRole("navigation", { name: "Request views" })).toBeTruthy();
      expect(screen.getByRole("form", { name: "Find a request" })).toBeTruthy();
    }
    const queueLinks = screen.queryAllByRole("link", { name: "demo-queue" });
    queueLinks.forEach(link => expect(link.getAttribute("href")).toBe("/sq/queue/demo-queue"));
    const trail = screen.queryByRole("navigation", { name: "Breadcrumb" });
    expect(trail !== null).toBe(breadcrumb);
    if (trail !== null) {
      expect(within(trail).getByRole("link", { name: "Queues" }).getAttribute("href")).toBe("/sq");
    }
  });

  it("renders a page without refresh controls outside an app", async () => {
    const result = await web.handle({ path: "/sq", search: {} });
    if (result.kind !== "render") {
      throw new Error("Expected a rendered page");
    }
    render(<SubmitQueuePage model={result.model} />);
    expect(screen.queryByRole("button", { name: "Refresh" })).toBeNull();
  });

  it("keeps queue view shortcuts, filtering and request rows alongside a pause message", async () => {
    const result = await createSubmitQueueWeb({
      gateway: createFakeGatewayReader({
        requests: [gatewayRequestFixture({ sqid: "12" })],
        queueStatus: {
          queue: "demo-queue", rejectLands: false, freezeProcessing: true,
          observedAtMs: 1_700_000_000_000n, reason: "**Scheduled maintenance**",
        },
      }),
      paths: new WebPaths({ basePath: "/sq" }),
    }).handle({ path: "/sq/queue/demo-queue", search: {} });
    if (result.kind !== "render") {
      throw new Error("Expected a queue page");
    }
    render(<SubmitQueueApp model={result.model} />);
    const views = screen.getByRole("navigation", { name: "Request views" });
    for (const name of ["Active", "Completed", "All"]) {
      expect(within(views).getByRole("link", { name }).getAttribute("href")).toMatch(/^\/sq\/queue\/demo-queue/);
    }
    expect(within(views).getByRole("link", { name: "All" })).toHaveAttribute("aria-current", "page");
    expect(screen.getByRole("combobox", { name: "Filter requests by status" })).toBeTruthy();
    expect(screen.getByRole("form", { name: "Find a request" })).toBeTruthy();
    expect(screen.getByRole("link", { name: "12" })).toBeTruthy();
    expect(within(screen.getByRole("region", { name: "Queue status" })).getByText("Scheduled maintenance")).toBeTruthy();
  });

  it("keeps the queue directory visible through a transient failure", async () => {
    const result = await web.handle({ path: "/sq", search: {} });
    if (result.kind !== "render" || result.model.kind !== "queues") {
      throw new Error("Expected the queue directory");
    }
    const { rerender } = render(<SubmitQueuePage model={result.model} />);
    rerender(<SubmitQueuePage model={{ ...result.model, result: { ok: false, error: webErrorForGatewayCode("unavailable") } }} />);
    const stale = screen.getByText(/Showing the last successful snapshot \(stale\); updates are unavailable/);
    expect(stale.querySelector("time")?.getAttribute("datetime")).toBe(new Date(result.model.readAtMs!).toISOString());
    expect(screen.getByRole("link", { name: "demo-queue" })).toBeTruthy();
  });

  it("recovers an initial read failure through one host refresh without enabling polling", async () => {
    const reader = createFakeGatewayReader();
    const listQueues = vi.spyOn(reader, "listQueues").mockRejectedValueOnce(new ConnectError("offline", Code.Unavailable));
    let clock = 1_000;
    const module = createSubmitQueueWeb({ gateway: reader, now: () => clock });
    const initial = await module.handle({ path: "/", search: {} });
    if (initial.kind !== "render") throw new Error("Expected a failed page model");
    const initialModel = initial.model;
    function Host() {
      const [model, setModel] = useState<SubmitQueuePageModel>(initialModel);
      return <WebNavigationProvider value={{ refresh: async () => {
        const result = await module.handle({ path: "/", search: {} });
        if (result.kind === "render") flushSync(() => setModel(result.model));
      } }}><SubmitQueueApp model={model} /></WebNavigationProvider>;
    }
    render(<Host />);
    expect(screen.getByRole("alert").textContent).toContain("SubmitQueue is unavailable");
    const retry = screen.getByRole("button", { name: "Refresh page now" });
    expect(retry.textContent).toBe("Retry");
    retry.focus();
    clock = 2_000;
    await act(async () => fireEvent.click(retry));
    expect(screen.getByRole("link", { name: "demo-queue" })).toBeTruthy();
    expect(screen.queryByRole("alert")).toBeNull();
    expect(screen.getByText(/Queues last read:/).querySelector("time")?.getAttribute("datetime")).toBe(new Date(clock).toISOString());
    expect(screen.getByText("Refresh complete.")).toBeTruthy();
    expect(document.activeElement).toBe(retry);
    expect(screen.getByRole("button", { name: /auto-refresh/i }).getAttribute("aria-pressed")).toBe("false");
    expect(listQueues).toHaveBeenCalledTimes(2);
  });

  it("delegates change-version navigation through the host adapter", async () => {
    const result = await web.handle({ path: "/sq/queue/demo-queue/change/github/github.com/uber/submitqueue/pull/123", search: {} });
    if (result.kind !== "render") {
      throw new Error("Expected a change page");
    }
    const navigate = vi.fn();
    render(<WebNavigationProvider value={{ push: navigate }}><SubmitQueueApp model={result.model} /></WebNavigationProvider>);
    fireEvent.click(screen.getByRole("combobox"));
    fireEvent.click(await screen.findByRole("option", { name: sha }));
    expect(navigate).toHaveBeenCalledWith(`/sq/queue/demo-queue/change/github/github.com/uber/submitqueue/pull/123/${sha}`);
  });

  it.each(["not-found", "unauthorized"] as const)("renders the shared %s state", kind => {
    render(<SubmitQueueStatePage kind={kind} homeHref="/sq" />);
    expect(screen.getByRole("heading", { name: kind === "not-found" ? "Request not found" : "Authentication required" })).toBeTruthy();
  });
});
