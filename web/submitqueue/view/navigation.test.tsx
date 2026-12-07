import type { ReactNode } from "react";
import { afterEach, describe, expect, it, vi } from "vitest";
import { fireEvent, render, screen, within } from "../../platform/test/rtl.js";
import { WebNavigationProvider, type WebLinkProps } from "@submitqueue/web-platform";
import type { RequestDetailModel, WebPageModel } from "../entity/index.js";
import { QueueDirectory, RequestDetail, RequestList, RequestLookup } from "./components.js";
import { WebApp } from "./web-app.js";

const queues = [{ name: "alpha-queue", description: "" }, { name: "other-queue", description: "" }];
const detail: RequestDetailModel = {
  request: {
    queue: "alpha-queue", sqid: "opaque/%/..", status: "landed",
    changeUris: ["github://github.com/owner/repo/pull/7/0123456789abcdef0123456789abcdef01234567"],
    receivedAtMs: 1, updatedAtMs: 2, lastError: null, metadata: {},
  },
  history: [], historyError: null,
};

function RouterLink({ onClick, ...props }: WebLinkProps) {
  return <a {...props} onClick={event => { onClick?.(event); event.preventDefault(); }} />;
}

function routed(children: ReactNode) {
  return <WebNavigationProvider value={{ Link: RouterLink }}>{children}</WebNavigationProvider>;
}

afterEach(() => {
  window.sessionStorage.clear();
  window.history.replaceState({}, "", "/");
});

describe("queue and request discovery", () => {
  it("filters the existing catalog, distinguishes no matches, and can clear without hiding configured queues", () => {
    render(<QueueDirectory queues={queues} />);
    const input = screen.getByRole("searchbox", { name: "Find a queue" });
    fireEvent.change(input, { target: { value: "ALPHA" } });
    expect(screen.getByRole("link", { name: "alpha-queue" })).toBeTruthy();
    expect(screen.queryByRole("link", { name: "other-queue" })).toBeNull();
    fireEvent.change(input, { target: { value: "missing" } });
    expect(screen.getByText("No queues match your search.")).toBeTruthy();
    expect(screen.queryByText("No queues are configured.")).toBeNull();
    fireEvent.change(input, { target: { value: "" } });
    expect(screen.getByRole("link", { name: "other-queue" })).toBeTruthy();
  });

  it("keeps an empty configuration distinct from a search with no matches", () => {
    render(<QueueDirectory queues={[]} />);
    expect(screen.getByText("No queues are configured.")).toBeTruthy();
    expect(screen.queryByRole("searchbox")).toBeNull();
    expect(screen.queryByRole("form", { name: "Find a request" })).toBeNull();
  });

  it.each([
    ["opaque/%/..", "opaque/%25/~.."], [".", "~."], ["..", "~.."], ["00042", "00042"],
    ["/..", "%2F.."], ["a//b", "a%2F%2Fb"],
  ])("opens the opaque ID %s only within the selected queue", (sqid, encoded) => {
    const push = vi.fn();
    const model: WebPageModel = { key: "queue", title: "Queue", refresh: { terminal: true, transientFailureCount: 0, refreshHref: null } };
    const view = render(<WebNavigationProvider value={{ push }}><WebApp model={model}>
      <RequestLookup queue="alpha-queue" basePath="/sq" />
    </WebApp></WebNavigationProvider>);
    const button = screen.getByRole("button", { name: "Open request" });
    expect(button.hasAttribute("disabled")).toBe(true);
    fireEvent.change(screen.getByRole("textbox", { name: "Request ID" }), { target: { value: sqid } });
    fireEvent.submit(screen.getByRole("form", { name: "Find a request" }));
    expect(push).toHaveBeenLastCalledWith(`/sq/queue/alpha-queue/request/${encoded}`);
    view.rerender(<WebNavigationProvider value={{ push }}><WebApp model={model}>
      <RequestLookup queue="other-queue" basePath="/sq" />
    </WebApp></WebNavigationProvider>);
    fireEvent.submit(screen.getByRole("form", { name: "Find a request" }));
    expect(push.mock.calls.at(-1)?.[0]).toContain("/sq/queue/other-queue/request/");
  });
});

describe("request return context", () => {
  function openRequest(click: Record<string, unknown> = {}) {
    window.history.replaceState({}, "", "/sq/queue/alpha-queue?status=landed&page=opaque-cursor");
    const list = render(routed(<RequestList queue="alpha-queue" requests={[detail.request]} basePath="/sq" />));
    fireEvent.click(screen.getByRole("link", { name: detail.request.sqid }), click);
    list.unmount();
    return render(routed(<RequestDetail model={detail} basePath="/sq" />));
  }

  it("returns to the originating same-queue filter without copying a cursor or adding request URL parameters", () => {
    const view = openRequest();
    const breadcrumb = screen.getByRole("navigation", { name: "Breadcrumb" });
    expect(within(breadcrumb).getByRole("link", { name: "alpha-queue" }).getAttribute("href"))
      .toBe("/sq/queue/alpha-queue?status=landed");
    expect(screen.getByRole("link", { name: "Summary" }).getAttribute("href"))
      .toBe("/sq/queue/alpha-queue/request/opaque/%25/~..");
    fireEvent.click(screen.getByRole("link", { name: /^History/u }));
    view.unmount();
    const history = render(routed(<RequestDetail model={detail} basePath="/sq" view="history" />));
    expect(within(screen.getByRole("navigation", { name: "Breadcrumb" })).getByRole("link", { name: "alpha-queue" }).getAttribute("href"))
      .toBe("/sq/queue/alpha-queue?status=landed");
    history.unmount();
    render(<RequestDetail model={detail} basePath="/sq" />);
    expect(within(screen.getByRole("navigation", { name: "Breadcrumb" })).getByRole("link", { name: "alpha-queue" }).getAttribute("href"))
      .toBe("/sq/queue/alpha-queue");
  });

  it("keeps the originating filter when a history refresh becomes stale", () => {
    const view = openRequest();
    view.rerender(routed(<RequestDetail model={{
      ...detail,
      historyError: { kind: "transient", title: "History unavailable", message: "Try again", retryable: true },
    }} basePath="/sq" />));
    expect(within(screen.getByRole("navigation", { name: "Breadcrumb" })).getByRole("link", { name: "alpha-queue" }).getAttribute("href"))
      .toBe("/sq/queue/alpha-queue?status=landed");
    expect(screen.getByText(/Showing the last successful snapshot \(stale\)/)).toBeTruthy();
    expect(screen.getByText("Build observations are unavailable because history could not be loaded.")).toBeTruthy();
  });

  it.each([{ metaKey: true }, { ctrlKey: true }, { shiftKey: true }, { button: 1 }])(
    "leaves modified clicks and new tabs without return context: %j", click => {
      openRequest(click);
      expect(within(screen.getByRole("navigation", { name: "Breadcrumb" })).getByRole("link", { name: "alpha-queue" }).getAttribute("href"))
        .toBe("/sq/queue/alpha-queue");
    },
  );

  it("does not transfer return context when clicking the already-active tab before reloading", () => {
    const view = openRequest();
    fireEvent.click(screen.getByRole("link", { name: "Summary" }));
    view.unmount();
    render(<RequestDetail model={detail} basePath="/sq" />);
    expect(within(screen.getByRole("navigation", { name: "Breadcrumb" })).getByRole("link", { name: "alpha-queue" }).getAttribute("href"))
      .toBe("/sq/queue/alpha-queue");
  });

  it("does not accept context for another queue or an arbitrary return URL", () => {
    window.sessionStorage.setItem("submitqueue.request-return", JSON.stringify({
      queue: "other-queue", sqid: detail.request.sqid, basePath: "/sq", statuses: ["landed"], href: "https://other.example",
    }));
    render(<RequestDetail model={detail} basePath="/sq" />);
    expect(within(screen.getByRole("navigation", { name: "Breadcrumb" })).getByRole("link", { name: "alpha-queue" }).getAttribute("href"))
      .toBe("/sq/queue/alpha-queue");
  });
});

describe("source-review navigation", () => {
  it("keeps submission history and adds a separately named source review only when the host permits it", () => {
    const model: WebPageModel = {
      key: "request", title: "Request", githubReviewHosts: ["github.com"],
      refresh: { terminal: true, transientFailureCount: 0, refreshHref: null },
    };
    const view = render(<WebApp model={model}><RequestList queue="alpha-queue" requests={[detail.request]} /></WebApp>);
    expect(screen.getByRole("link", { name: detail.request.changeUris[0]! }).getAttribute("href"))
      .toBe("/queue/alpha-queue/change/github/github.com/owner/repo/pull/7");
    const source = screen.getByRole("link", { name: "Open source review for PR #7 (opens in a new tab)" });
    expect(source.getAttribute("href")).toBe("https://github.com/owner/repo/pull/7");
    expect(source.getAttribute("rel")).toBe("noopener noreferrer");
    view.rerender(<WebApp model={{ ...model, githubReviewHosts: [] }}><RequestList queue="alpha-queue" requests={[detail.request]} /></WebApp>);
    expect(screen.queryByRole("link", { name: /Open source review/ })).toBeNull();
    expect(screen.getByRole("link", { name: detail.request.changeUris[0]! })).toBeTruthy();
  });
});
