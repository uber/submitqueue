import { act, fireEvent, render, screen } from "../../platform/test/rtl.js";
import type { ReactNode } from "react";
import { afterEach, describe, expect, it, vi } from "vitest";

import type { WebPageModel } from "../entity/index.js";
import { WebNavigationProvider, type WebNavigation } from "@submitqueue/web-platform";
import { WebRefreshControl } from "./refresh-control.js";
import { useWebApp, WebApp, WebLink } from "./web-app.js";

function pageModel(title: string, refreshHref: string | null = null): WebPageModel {
  return { key: title, title, refresh: { terminal: false, transientFailureCount: 0, refreshHref } };
}

function Page({ model }: { model: WebPageModel }) {
  const app = useWebApp();
  return <main>
    <h1>{model.title}</h1>
    <button type="button" onClick={() => void app?.navigate("/next")}>Go</button>
    <WebRefreshControl refresh={model.refresh} />
  </main>;
}

function renderApp(model: WebPageModel, navigation: WebNavigation) {
  return render(<WebNavigationProvider value={navigation}><WebApp model={model}><Page model={model} /></WebApp></WebNavigationProvider>);
}

afterEach(() => { vi.useRealTimers(); vi.restoreAllMocks(); });

describe("WebApp", () => {
  it("refreshes through the host, moving a snapshot page to its refresh target", async () => {
    vi.useFakeTimers();
    const refresh = vi.fn(async () => undefined);
    renderApp(pageModel("Snapshot", "/latest"), { refresh });

    await act(async () => vi.advanceTimersByTime(30_000));
    expect(refresh).not.toHaveBeenCalled();
    fireEvent.click(screen.getByRole("button", { name: /auto-refresh/i }));
    await act(async () => vi.advanceTimersByTime(10_000));

    expect(refresh).toHaveBeenCalledWith("/latest");
  });

  it("navigates through the host router", () => {
    const push = vi.fn();
    renderApp(pageModel("First"), { push });

    fireEvent.click(screen.getByRole("button", { name: "Go" }));

    expect(push).toHaveBeenCalledWith("/next");
  });

  it("renders whatever model the host passes next", () => {
    const navigation = {};
    const { rerender } = renderApp(pageModel("First"), navigation);

    const second = pageModel("Second");
    rerender(<WebNavigationProvider value={navigation}><WebApp model={second}><Page model={second} /></WebApp></WebNavigationProvider>);

    expect(screen.getByRole("heading").textContent).toBe("Second");
  });

  it("omits auto-refresh when the host cannot refresh in place", () => {
    renderApp(pageModel("First"), {});
    expect(screen.queryByRole("button", { name: /auto-refresh/i })).toBeNull();
  });

  it("refreshes once without enabling polling, retaining focus and preventing duplicate reads", async () => {
    vi.useFakeTimers();
    let complete!: () => void;
    const refresh = vi.fn(() => new Promise<void>(resolve => { complete = resolve; }));
    renderApp(pageModel("Queue"), { refresh });
    const button = screen.getByRole("button", { name: "Refresh page now" });
    button.focus();
    fireEvent.click(button);
    expect(button.getAttribute("aria-busy")).toBe("true");
    fireEvent.click(button);
    await act(async () => vi.advanceTimersByTime(30_000));
    expect(refresh).toHaveBeenCalledTimes(1);
    await act(async () => complete());
    expect(button.getAttribute("aria-busy")).toBe("false");
    expect(document.activeElement).toBe(button);
    expect(screen.getByText("Refresh complete.")).toBeTruthy();
    expect(screen.getByRole("button", { name: /auto-refresh/i }).getAttribute("aria-pressed")).toBe("false");
    await act(async () => vi.advanceTimersByTime(30_000));
    expect(refresh).toHaveBeenCalledTimes(1);
  });

  it("keeps a failed refresh retryable and never calls the host while offline or on a permanent read failure", async () => {
    const refresh = vi.fn(async () => { throw new Error("transport unavailable"); });
    const model = pageModel("Queue");
    const view = renderApp(model, { refresh });
    const button = screen.getByRole("button", { name: "Refresh page now" });
    await act(async () => fireEvent.click(button));
    expect(screen.getByText("Refresh failed. Try again.")).toBeTruthy();
    vi.spyOn(navigator, "onLine", "get").mockReturnValue(false);
    await act(async () => fireEvent.click(button));
    expect(screen.getByText(/Refresh paused/)).toBeTruthy();
    expect(refresh).toHaveBeenCalledTimes(1);
    vi.restoreAllMocks();
    const permanent = { ...model, refresh: { ...model.refresh, manualRefreshAllowed: false } };
    view.rerender(<WebNavigationProvider value={{ refresh }}><WebApp model={permanent}><Page model={permanent} /></WebApp></WebNavigationProvider>);
    await act(async () => fireEvent.click(button));
    expect(button.getAttribute("aria-disabled")).toBe("true");
    expect(refresh).toHaveBeenCalledTimes(1);
  });

  it("shares an in-flight manual read with an automatic refresh instead of overlapping host transitions", async () => {
    vi.useFakeTimers();
    let complete!: () => void;
    const refresh = vi.fn(() => new Promise<void>(resolve => { complete = resolve; }));
    renderApp(pageModel("Queue"), { refresh });
    fireEvent.click(screen.getByRole("button", { name: "Refresh page now" }));
    fireEvent.click(screen.getByRole("button", { name: /auto-refresh/i }));
    await act(async () => vi.advanceTimersByTime(10_000));
    expect(refresh).toHaveBeenCalledTimes(1);
    await act(async () => complete());
    expect(screen.getByRole("button", { name: "Refresh page now" }).getAttribute("aria-busy")).toBe("false");
  });

  it("does not announce an incomplete page read as successfully refreshed", async () => {
    const model = pageModel("Queue");
    model.refresh.readFailed = true;
    model.refresh.terminal = true;
    renderApp(model, { refresh: async () => undefined });
    expect(screen.getByRole("button", { name: "Refresh page now" }).getAttribute("aria-disabled")).toBe("false");
    await act(async () => fireEvent.click(screen.getByRole("button", { name: "Refresh page now" })));
    expect(screen.getByText("Refresh finished; some data is still unavailable.")).toBeTruthy();
    expect(screen.queryByText("Refresh complete.")).toBeNull();
  });
});

describe("WebLink", () => {
  it("renders the host link component when one is supplied", () => {
    const Link = ({ href, children }: { href: string; children?: ReactNode }) => <a data-host-link href={href}>{children}</a>;
    render(<WebNavigationProvider value={{ Link }}><WebLink href="/next">Next</WebLink></WebNavigationProvider>);
    expect(screen.getByRole("link").hasAttribute("data-host-link")).toBe(true);
  });

  it("renders a plain anchor otherwise", () => {
    render(<WebLink href="/next">Next</WebLink>);
    expect(screen.getByRole("link").getAttribute("href")).toBe("/next");
  });
});

describe("WebRefreshControl", () => {
  it("renders nothing outside a WebApp", () => {
    render(<WebRefreshControl refresh={pageModel("Alone").refresh} />);
    expect(screen.queryByRole("button")).toBeNull();
  });
});
