import { fireEvent, render, screen, within } from "../../platform/test/rtl.js";
import { describe, expect, it, vi } from "vitest";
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

  it("keeps the queue directory visible through a transient failure", async () => {
    const result = await web.handle({ path: "/sq", search: {} });
    if (result.kind !== "render" || result.model.kind !== "queues") {
      throw new Error("Expected the queue directory");
    }
    const { rerender } = render(<SubmitQueuePage model={result.model} />);
    rerender(<SubmitQueuePage model={{ ...result.model, result: { ok: false, error: webErrorForGatewayCode("unavailable") } }} />);
    expect(screen.getByText("Showing the last successful snapshot; updates are unavailable.")).toBeTruthy();
    expect(screen.getByRole("link", { name: "demo-queue" })).toBeTruthy();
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
