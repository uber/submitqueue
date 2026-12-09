import { act, fireEvent, render, screen, within } from "../../platform/test/rtl.js";
import { describe, expect, it, vi } from "vitest";
import { RequestPagesProvider, WebNavigationProvider, type RequestPageLoader } from "@submitqueue/web-platform";
import { WebApp } from "./web-app.js";
import { ChangeSubmissions, QueueDirectory, QueueRequests, QueueStatusFilter, QueueStatusPresets, RequestDetail, RequestDetailView, RequestHistory, RequestList, RequestStatus } from "./components.js";
import type { ChangeDetailModel, RequestDetailModel } from "../entity/index.js";

const request = {
  sqid: "demo-queue/1",
  queue: "demo-queue",
  changeUris: ["github://github.com/uber/submitqueue/pull/1/abc"],
  receivedAtMs: 1_700_000_000_000,
  updatedAtMs: 1_700_000_065_000,
  status: "speculating",
  lastError: null,
  metadata: { batch: "batch-1" },
};

describe("request components", () => {
  it("renders a linked queue request with its complete sqid", () => {
    render(<RequestList queue="demo-queue" requests={[request]} />);

    const link = screen.getByRole("link", { name: "demo-queue/1" });
    expect(link.getAttribute("href")).toBe(
      "/queue/demo-queue/request/demo-queue/1",
    );
    expect(screen.getByText("Speculating").closest("[data-tone]")?.getAttribute("data-tone")).toBe("progress");
    expect(screen.getByText("Nov 14, 2023, 10:13:20 PM UTC")).toBeTruthy();
    expect(screen.getByText("Nov 14, 2023, 10:14:25 PM UTC")).toBeTruthy();
  });

  it("shows an unreported update time as a dash", () => {
    render(<RequestList queue="demo-queue" requests={[{ ...request, updatedAtMs: null }]} />);
    const row = screen.getAllByRole("row")[1]!;
    expect(within(row).getAllByRole("cell")[4]?.textContent).toBe("—");
  });

  it.each([
    { name: "a landed request stops at its update time", status: "landed", updatedAtMs: 1_700_000_065_000, expected: "1m 05s" },
    { name: "a cancelled request stops at its update time", status: "cancelled", updatedAtMs: 1_700_007_800_000, expected: "2h 10m" },
    { name: "a finished request with no update time has no duration", status: "error", updatedAtMs: null, expected: "—" },
  ])("shows the duration of $name", ({ status, updatedAtMs, expected }) => {
    render(<RequestList queue="demo-queue" requests={[{ ...request, status, updatedAtMs }]} />);
    const row = screen.getAllByRole("row")[1]!;
    expect(within(row).getAllByRole("cell")[5]?.textContent).toBe(expected);
  });

  it("ticks the duration of an active request and leaves a finished one fixed", () => {
    vi.useFakeTimers();
    try {
      vi.setSystemTime(request.receivedAtMs + 5_000);
      render(<RequestList queue="demo-queue" requests={[
        request,
        { ...request, sqid: "demo-queue/2", status: "landed", updatedAtMs: request.receivedAtMs + 9_000 },
      ]} />);
      const durations = () => screen.getAllByRole("row").slice(1).map(row => within(row).getAllByRole("cell")[5]?.textContent);
      expect(durations()).toEqual(["5s", "9s"]);
      act(() => { vi.advanceTimersByTime(3_000); });
      expect(durations()).toEqual(["8s", "9s"]);
    } finally {
      vi.useRealTimers();
    }
  });

  it.each([
    { name: "an empty queue", filtered: false, complete: true, message: "No requests have been received on this queue." },
    { name: "no matches for a filter", filtered: true, complete: true, message: "No requests on this queue have the selected statuses." },
    { name: "a scan still in progress", filtered: true, complete: false, message: null },
  ])("describes $name accurately", ({ filtered, complete, message }) => {
    const { container } = render(<RequestList queue="demo-queue" requests={[]} filtered={filtered} complete={complete} />);
    expect(container.textContent).toBe(message ?? "");
  });

  it("renders ordered status/build history with expandable metadata", () => {
    const model: RequestDetailModel = {
      request: { ...request, status: "landed" },
      history: [
        {
          timestampMs: 1_700_000_000_000,
          type: "status",
          status: "started",
          event: null,
          lastError: null,
          metadata: {},
        },
        {
          timestampMs: 1_700_000_001_000,
          type: "event",
          status: null,
          event: "building",
          lastError: null,
          metadata: { build_url: "https://build.example/1" },
        },
      ],
      historyError: null,
    };
    render(<RequestDetail model={model} view="history" />);

    expect(screen.getByRole("heading", { level: 1 }).textContent).toContain("demo-queue/1");
    const history = screen.getByRole("list", { name: "Request history" });
    expect(within(history).getAllByRole("listitem")).toHaveLength(2);
    expect(within(history).getByText("Building")).toBeTruthy();
    fireEvent.click(within(history).getByText("Building"));
    expect(within(history).getByText("https://build.example/1")).toBeTruthy();
    fireEvent.click(screen.getByRole("combobox"));
    fireEvent.click(screen.getByRole("option", { name: "Occurrence events" }));
    expect(within(history).getAllByRole("listitem")).toHaveLength(1);
  });

  it("lists configured queues even when there is only one", () => {
    render(<QueueDirectory queues={[{ name: "demo-queue", description: "Demo gateway" }]} />);
    expect(screen.getByRole("link", { name: "demo-queue" }).getAttribute("href")).toBe("/queue/demo-queue");
  });

  it.each([
    { statuses: [] as string[], selected: "All" },
    { statuses: ["landed", "cancelled", "error"], selected: "Completed" },
    { statuses: ["landed"], selected: null },
    { statuses: ["waiting_for_owner"], selected: null },
  ])("links named views without a stale cursor and distinguishes custom selections: $selected", ({ statuses, selected }) => {
    render(<QueueStatusPresets queue="demo queue" statuses={statuses} basePath="/sq" />);
    const views = screen.getByRole("navigation", { name: "Request views" });
    const active = within(views).getByRole("link", { name: "Active" });
    const activeURL = new URL(active.getAttribute("href")!, "https://example.test");
    expect(activeURL.pathname).toBe("/sq/queue/demo%20queue");
    expect(activeURL.searchParams.getAll("status")).toContain("cancelling");
    expect(activeURL.searchParams.getAll("status")).not.toContain("accepting");
    expect(activeURL.searchParams.has("page")).toBe(false);
    expect(within(views).getByRole("link", { name: "Completed" }).getAttribute("href"))
      .toBe("/sq/queue/demo%20queue?status=cancelled&status=error&status=landed");
    expect(within(views).getByRole("link", { name: "All" }).getAttribute("href")).toBe("/sq/queue/demo%20queue");
    const current = within(views).queryByRole("link", { current: "page" });
    expect(current?.textContent ?? null).toBe(selected);
  });

  it("keeps custom statuses selectable alongside public lifecycle options", () => {
    const push = vi.fn();
    const page = { key: "queue", title: "demo-queue", refresh: { terminal: false, transientFailureCount: 0, refreshHref: null } };
    render(<WebNavigationProvider value={{ push }}><WebApp model={page}>
      <QueueStatusFilter queue="demo-queue" statuses={["waiting_for_owner"]} />
    </WebApp></WebNavigationProvider>);
    fireEvent.click(screen.getByRole("combobox", { name: /Filter requests by status$/ }));
    expect(screen.queryByRole("option", { name: "Accepting" })).toBeNull();
    fireEvent.click(screen.getByRole("option", { name: "Cancelling" }));
    expect(push).toHaveBeenCalledWith("/queue/demo-queue?status=cancelling&status=waiting_for_owner");
  });

  it("links change URIs to their change page by canonical label without exposing fake file hints", () => {
    const sha = "0123456789abcdef0123456789abcdef01234567";
    const raw = `git://git.example.com/demo/refs%2Fheads%2Fmain/${sha}?sq-files=demo%2Ffile.txt`;
    const clean = raw.split("?")[0]!;
    render(<RequestList queue="demo-queue" requests={[{ ...request, changeUris: [raw] }]} basePath="/sq" />);
    expect(screen.getByRole("link", { name: clean }).getAttribute("href"))
      .toBe("/sq/queue/demo-queue/change/git/git.example.com/demo/refs%2Fheads%2Fmain");
    expect(screen.queryByText(/sq-files=/)).toBeNull();
  });

  it("retains the last successful list on a transient failure, but not a permanent failure", () => {
    const view = render(<QueueRequests queue="demo-queue" routeKey="demo-queue:live"
      result={{ ok: true, data: { requests: [request], nextHref: null } }} />);
    const error = { kind: "transient" as const, title: "Unavailable", message: "Retry", retryable: true };
    view.rerender(<QueueRequests queue="demo-queue" routeKey="demo-queue:live" result={{ ok: false, error }} />);
    expect(screen.getByRole("link", { name: request.sqid })).toBeTruthy();
    expect(screen.getByText(/last successful snapshot/)).toBeTruthy();
    view.rerender(<QueueRequests queue="demo-queue" routeKey="demo-queue:live" result={{ ok: false, error: { ...error, retryable: false } }} />);
    expect(screen.queryByRole("link", { name: request.sqid })).toBeNull();
  });

  it("removes the last matching request on a complete filtered refresh, but not on a refresh failure", () => {
    const view = render(<QueueRequests queue="demo-queue" routeKey="demo-queue:speculating:live" filtered
      result={{ ok: true, data: { requests: [request], nextHref: null } }} />);
    expect(screen.getByRole("link", { name: request.sqid })).toBeVisible();

    view.rerender(<QueueRequests queue="demo-queue" routeKey="demo-queue:speculating:live" filtered
      result={{ ok: false, error: { kind: "transient", title: "Unavailable", message: "Retry", retryable: true } }} />);
    expect(screen.getByRole("link", { name: request.sqid })).toBeVisible();
    expect(screen.getByText(/last successful snapshot/)).toBeVisible();
    screen.getByRole("link", { name: request.sqid }).focus();

    view.rerender(<QueueRequests queue="demo-queue" routeKey="demo-queue:speculating:live" filtered
      result={{ ok: true, data: { requests: [], nextHref: null } }} />);
    expect(screen.queryByRole("link", { name: request.sqid })).not.toBeInTheDocument();
    expect(screen.getByText("No requests on this queue have the selected statuses.")).toBeVisible();
    expect(document.activeElement).not.toBe(document.body);
    expect(screen.getByRole("group", { name: "Filtered requests" })).toHaveFocus();
    const pagination = screen.getByRole("status");
    expect(pagination).toHaveTextContent("No requests to load");
    expect(pagination).toHaveTextContent("0 displayed requests");
  });

  it("leaves focus outside the list alone when a filtered refresh removes the last matching request", () => {
    function App({ requests }: { requests: typeof request[] }) {
      return <>
        <button type="button">Queue control</button>
        <QueueRequests queue="demo-queue" routeKey="demo-queue:speculating:live" filtered
          result={{ ok: true, data: { requests, nextHref: null } }} />
      </>;
    }
    const view = render(<App requests={[request]} />);
    screen.getByRole("link", { name: request.sqid }).focus();
    const control = screen.getByRole("button", { name: "Queue control" });
    control.focus();

    view.rerender(<App requests={[]} />);
    expect(screen.queryByRole("link", { name: request.sqid })).not.toBeInTheDocument();
    expect(control).toHaveFocus();
  });

  it.each(["/latest-page", "/original-page"])("restarts a partial filtered refresh at %s without accepting an old continuation", async latestHref => {
    const originalHref = "/original-page";
    const stable = { ...request, sqid: "demo-queue/2" };
    const arrived = { ...request, sqid: "demo-queue/3" };
    const departed = { ...request, sqid: "demo-queue/0" };
    let finishOld!: (value: Awaited<ReturnType<RequestPageLoader>>) => void;
    const loadPage = vi.fn<RequestPageLoader>()
      .mockImplementationOnce(() => new Promise(resolve => { finishOld = resolve; }))
      .mockResolvedValueOnce({ requests: [request], nextHref: null });
    function App({ latest = false }: { latest?: boolean }) {
      return <RequestPagesProvider loadPage={loadPage}>
        <QueueRequests queue="demo-queue" routeKey="demo-queue:speculating:live" filtered result={{
          ok: true, data: latest
            ? { requests: [arrived, stable], nextHref: latestHref }
            : { requests: [stable, request], nextHref: originalHref },
        }} />
      </RequestPagesProvider>;
    }
    const view = render(<App />);
    fireEvent.click(screen.getByRole("button", { name: "Load more requests" }));
    expect(loadPage).toHaveBeenCalledWith(originalHref, expect.any(AbortSignal));
    screen.getByRole("link", { name: stable.sqid }).focus();
    view.rerender(<App latest />);
    expect(loadPage.mock.calls[0]![1].aborted).toBe(true);
    expect(screen.getByRole("link", { name: arrived.sqid })).toBeVisible();
    expect(screen.getByRole("link", { name: stable.sqid })).toHaveFocus();
    expect(screen.queryByRole("link", { name: request.sqid })).not.toBeInTheDocument();

    await act(async () => finishOld({ requests: [departed], nextHref: null }));
    expect(screen.queryByRole("link", { name: departed.sqid })).not.toBeInTheDocument();
    await act(async () => fireEvent.click(screen.getByRole("button", { name: "Load more requests" })));
    expect(loadPage).toHaveBeenLastCalledWith(latestHref, expect.any(AbortSignal));
    expect(screen.getByRole("link", { name: request.sqid })).toBeVisible();
    expect(screen.getByRole("status")).toHaveTextContent("3 displayed requests");
  });

  it("does not describe unavailable history as empty and copies the opaque ID", async () => {
    const writeText = vi.fn(async () => undefined);
    Object.defineProperty(navigator, "clipboard", { configurable: true, value: { writeText } });
    render(<RequestDetail model={{
      request, history: [], historyError: {
        kind: "transient", title: "Unavailable", message: "Try again", retryable: true,
      },
    }} />);
    expect(screen.getByText("History unavailable")).toBeTruthy();
    expect(screen.getByText("Build observations are unavailable because history could not be loaded.")).toBeTruthy();
    expect(screen.queryByText("No build observations are present in the retained history.")).toBeNull();
    expect(screen.queryByText("No history has been retained for this request.")).toBeNull();
    await act(async () => fireEvent.click(screen.getByRole("button", { name: "Copy ID" })));
    await vi.waitFor(() => expect(writeText).toHaveBeenCalledWith(request.sqid));
  });

  it.each([
    ["duplicate", "Duplicate request", { duplicate_of: "other/id%2" }],
    ["merge_conflict", "Merge conflict", { conflicting_files: "dir/file one\nother/file" }],
    ["validation_rejected", "Validation rejected", {}],
    ["build_failed", "Build verification failed", {}],
    ["land_failed", "Could not land", {}],
    ["future", "Unclassified error", {}],
  ] as const)("explains recorded %s failures without hiding their original details", (failure_category, title, extra) => {
    render(<RequestDetail model={{
      request: { ...request, status: "error", lastError: "Original error", metadata: { failure_category, ...extra } },
      history: [], historyError: null,
    }} basePath="/sq" />);
    expect(screen.getByRole("heading", { name: title })).toBeTruthy();
    expect(screen.getAllByText("Original error").length).toBeGreaterThan(0);
    expect(screen.getByText("Request metadata")).toBeTruthy();
    if (failure_category === "duplicate") {
      expect(screen.getByRole("link", { name: "other/id%2" }).getAttribute("href")).toBe("/sq/queue/demo-queue/request/other/id%252");
    }
    if (failure_category === "merge_conflict") {
      expect(screen.getByText("Reported conflicting files (this list may be incomplete):")).toBeTruthy();
      expect(screen.getByText("dir/file one")).toBeTruthy();
    }
  });

  it("shows observed attempts and path events without fabricating live outcomes", () => {
    const metadata = { batch_id: "batch", path_id: "path", attempt: "1", build_id: "build", build_url: "https://ci.example/1" };
    const event = (name: string, values: Record<string, string>, timestampMs: number) => ({
      type: "event" as const, status: null, event: name, lastError: null, metadata: values, timestampMs,
    });
    render(<RequestDetail model={{
      request: { ...request, status: "error", metadata: { failure_category: "build_failed" } },
      history: [
        event("building", metadata, 1),
        event("built", metadata, 2),
        event("building", { ...metadata, attempt: "2", build_id: "next", build_url: "javascript:alert(1)" }, 3),
        event("waiting", { path_id: "path" }, 4),
        event("invalidated", { path_id: "path" }, 5),
      ],
      historyError: null,
    }} />);
    const attempts = screen.getByRole("list", { name: "Build attempts" });
    expect(within(attempts).getAllByRole("listitem")).toHaveLength(2);
    expect(within(attempts).getByText("Passed", { exact: false })).toBeTruthy();
    expect(within(attempts).getByText("Outcome not recorded", { exact: false })).toBeTruthy();
    const link = within(attempts).getByRole("link", { name: "Open build build (new tab)" });
    expect(link.getAttribute("href")).toBe("https://ci.example/1");
    expect(link.getAttribute("rel")).toBe("noopener noreferrer");
    expect(within(attempts).getAllByRole("link")).toHaveLength(1);
    expect(screen.getByText(/was observed waiting for dependencies/)).toBeTruthy();
    expect(screen.getByText(/was observed invalidated/)).toBeTruthy();
    expect(screen.queryByText("Running", { exact: true })).toBeNull();
  });

  it.each(["landed", "error"])("keeps recorded build outcomes independent of the request's %s status", status => {
    const event = (name: string, buildID: string, attempt: string, buildURL?: string) => ({
      type: "event" as const, status: null, event: name, timestampMs: 1, lastError: null,
      metadata: { batch_id: "batch", path_id: "path", build_id: buildID, attempt, ...(buildURL ? { build_url: buildURL } : {}) },
    });
    render(<RequestDetail model={{
      request: { ...request, status },
      history: [
        event("built", "passed", "1", "https://ci.example/passed"),
        event("build_failed", "failed", "2", "https://ci.example/failed"),
        event("build_cancelled", "cancelled", "3"),
        event("building", "old", "4", "javascript:alert(1)"),
      ],
      historyError: null,
    }} />);
    const attempts = screen.getByRole("list", { name: "Build attempts" });
    expect(within(attempts).getAllByRole("listitem")).toHaveLength(4);
    for (const label of ["Passed", "Failed", "Cancelled", "Outcome not recorded"]) {
      expect(within(attempts).getByText(new RegExp(`· ${label}$`, "u"))).toBeTruthy();
    }
    expect(within(attempts).getByRole("link", { name: "Open build failed (new tab)" }).getAttribute("href")).toBe("https://ci.example/failed");
    expect(within(attempts).getAllByRole("link")).toHaveLength(2);
    expect(screen.getByText(status === "landed" ? "Landed" : "Error", { exact: true })).toBeTruthy();
    expect(screen.queryByText("The request was cancelled.")).toBeNull();
  });

  it.each(["cancelling", "cancelled", "landed"])("keeps cancellation intent and its %s outcome separate", status => {
    render(<RequestDetail model={{
      request: { ...request, status },
      history: [{
        type: "status", status: "cancelling", event: null, timestampMs: 1, lastError: null,
        metadata: { reason: "Superseded by a newer change" },
      }], historyError: null,
    }} />);
    expect(screen.getByText("Recorded reason: Superseded by a newer change")).toBeTruthy();
    const explanation = status === "cancelling" ? "Cancellation was requested, but is not confirmed. Work may still land." :
      status === "cancelled" ? "The request was cancelled." :
        "Cancellation was requested. The current request status is Landed; the cancellation intent is not its outcome.";
    expect(screen.getByText(explanation)).toBeTruthy();
  });

  it("does not invent a cancellation reason or actor when none was recorded", () => {
    render(<RequestDetail model={{ request: { ...request, status: "cancelled" }, history: [], historyError: null }} />);
    expect(screen.queryByText(/Recorded reason/)).toBeNull();
    expect(screen.queryByText(/Cancelled by/)).toBeNull();
  });

  it("distinguishes a history filter with no matches from missing retained history", () => {
    render(<RequestHistory events={[{
      timestampMs: 100, type: "status", status: "started", event: null, lastError: null, metadata: {},
    }]} />);
    fireEvent.click(screen.getByRole("combobox"));
    fireEvent.click(screen.getByRole("option", { name: "Occurrence events" }));
    expect(screen.getByText("No events match this filter.")).toBeTruthy();
    expect(screen.queryByText("No history has been retained for this request.")).toBeNull();
  });

  it("retains history and its read time independently of a successful summary during a history outage", () => {
    const model: RequestDetailModel = {
      request, history: [{ timestampMs: 100, type: "event", event: "building", status: null, lastError: null, metadata: {} }],
      historyError: null,
    };
    const error = { kind: "transient" as const, title: "History unavailable", message: "Try again", retryable: true };
    const readTime = (label: string) => screen.getByText(new RegExp(`${label} last read:`)).querySelector("time")?.getAttribute("datetime");
    const view = render(<RequestDetailView result={{ ok: true, data: model }} readAtMs={1_000} view="history" />);
    view.rerender(<RequestDetailView result={{ ok: true, data: {
      ...model, request: { ...request, status: "landed" }, history: [], historyError: error,
    } }} readAtMs={2_000} view="history" />);
    expect(screen.getByText("Landed")).toBeTruthy();
    expect(screen.getByText("Building")).toBeTruthy();
    expect(readTime("Request summary")).toBe(new Date(2_000).toISOString());
    expect(readTime("History")).toBe(new Date(1_000).toISOString());
    expect(screen.getByText(/snapshot \(stale\)/)).toBeTruthy();
    expect(screen.queryByText("No history has been retained for this request.")).toBeNull();
    view.rerender(<RequestDetailView result={{ ok: true, data: model }} readAtMs={3_000} view="history" />);
    expect(readTime("History")).toBe(new Date(3_000).toISOString());
    expect(screen.queryByText(/snapshot \(stale\)/)).toBeNull();
    view.rerender(<RequestDetailView result={{ ok: false, error }} readAtMs={4_000} view="history" />);
    expect(readTime("History")).toBe(new Date(3_000).toISOString());
    expect(readTime("Request summary")).toBe(new Date(3_000).toISOString());
  });

  it("keeps current diagnosis truthful while retained history is stale", () => {
    const loaded: RequestDetailModel = {
      request, history: [{
        timestampMs: 100, type: "event", event: "building", status: null, lastError: null,
        metadata: { build_id: "build", build_url: "https://ci.example/1" },
      }], historyError: null,
    };
    const view = render(<RequestDetailView result={{ ok: true, data: loaded }} readAtMs={1_000} />);
    expect(screen.getByRole("list", { name: "Build attempts" })).toBeTruthy();
    const unavailable: RequestDetailModel = {
      request: { ...request, status: "error", metadata: { failure_category: "build_failed" } },
      history: [], historyError: { kind: "transient", title: "Unavailable", message: "Try again", retryable: true },
    };
    view.rerender(<RequestDetailView result={{ ok: true, data: unavailable }} readAtMs={2_000} />);
    expect(screen.getByRole("heading", { name: "Build verification failed" })).toBeTruthy();
    expect(screen.getByText("Build observations are unavailable because history could not be loaded.")).toBeTruthy();
    expect(screen.queryByRole("list", { name: "Build attempts" })).toBeNull();
    expect(screen.getByText(/History last read:/).querySelector("time")?.getAttribute("datetime")).toBe(new Date(1_000).toISOString());
    view.rerender(<RequestDetailView result={{ ok: true, data: unavailable }} readAtMs={2_000} view="history" />);
    expect(screen.getByText("Building")).toBeTruthy();
    expect(screen.getByText(/snapshot \(stale\)/)).toBeTruthy();
  });

  it("keeps repeated submissions for the same version separate", () => {
    render(<ChangeSubmissions model={{
      queue: "demo-queue", provider: "GitHub", host: "github.com",
      repository: "uber/submitqueue", review: "PR #123", pinnedVersion: null,
      window: { fromMs: 1, toMs: 2 },
      submissions: ["42", "38"].map(sqid => ({
        request: { ...request, sqid }, version: "same-sha", versionHref: "/version",
      })),
    }} />);
    const table = screen.getByRole("table", { name: "Change submissions" });
    expect(within(table).getAllByText("same-sha")).toHaveLength(2);
    expect(within(table).getByRole("link", { name: "38" }).getAttribute("href")).toBe("/queue/demo-queue/request/38");
  });

  it("navigates between versions through the enclosing app and keeps full versions in links", () => {
    const push = vi.fn();
    const version = "0123456789abcdef0123456789abcdef01234567";
    const change: ChangeDetailModel = {
      queue: "demo-queue", provider: "GitHub", host: "github.com",
      repository: "uber/submitqueue", review: "PR #123", pinnedVersion: null,
      logicalHref: "/logical", window: { fromMs: 1, toMs: 2 },
      submissions: [{ request, version, versionHref: `/logical/${version}` }],
    };
    const page = { key: "change", title: "PR #123", refresh: { terminal: true, transientFailureCount: 0, refreshHref: null } };
    render(<WebNavigationProvider value={{ push }}>
      <WebApp model={page}><ChangeSubmissions model={change} /></WebApp>
    </WebNavigationProvider>);
    fireEvent.click(screen.getByRole("combobox"));
    fireEvent.click(screen.getByRole("option", { name: version }));
    expect(push).toHaveBeenCalledWith(`/logical/${version}`);
    expect(screen.getByRole("link", { name: version }).getAttribute("href")).toBe(`/logical/${version}`);
  });

  it.each([
    { nextHref: "/change?page=next", latestHref: null },
    { nextHref: null, latestHref: "/change" },
  ])("renders page-scoped history and host-provided navigation: %j", pagination => {
    render(<ChangeSubmissions model={{
      queue: "demo-queue", provider: "Git", host: "git.example.com",
      repository: "demo", review: "refs/heads/main", pinnedVersion: null,
      window: { fromMs: 1, toMs: 2 }, submissions: [], pagination,
    }} />);
    expect(screen.getByText("No submissions were found on this page.")).toBeTruthy();
    expect(screen.queryByText("No submissions were found in this scope.")).toBeNull();
    expect(screen.getByRole("status").textContent).toContain("Showing matches from this page");
    if (pagination.nextHref) {
      expect(screen.getByRole("link", { name: "Continue history scan" }).getAttribute("href")).toBe(pagination.nextHref);
      expect(screen.getByRole("status").textContent).toContain("More queue requests remain");
    } else {
      expect(screen.queryByRole("link", { name: "Continue history scan" })).toBeNull();
      expect(screen.getByRole("link", { name: "Latest history" }).getAttribute("href")).toBe(pagination.latestHref);
    }
  });

  it("shows unknown statuses safely", () => {
    render(<RequestStatus status="new_pipeline_step" />);
    expect(screen.getByText("New Pipeline Step").closest("[data-tone]")?.getAttribute("data-tone")).toBe("neutral");
  });
});

describe("request dependency snapshots", () => {
  function waitingModel(): RequestDetailModel {
    return {
      request, history: [], historyError: null,
      dependencyObservation: {
        state: "waiting", observedAtMs: Date.now(), pathId: "tested-path",
        dependencies: [
          { sqid: "raw/id%", batchId: "batch-a", batchState: "landing" },
          { sqid: ".", batchId: "batch-b", batchState: "cancelling" },
        ],
      },
    };
  }

  it("keeps observed builds separate from raw, queue-scoped dependency evidence and batch states", () => {
    const model = waitingModel();
    render(<RequestDetail model={{ ...model, history: [
      { type: "event", status: null, event: "built", timestampMs: Date.now(), lastError: null, metadata: { batch_id: "batch-head", path_id: "tested-path", build_id: "recorded-build", attempt: "1" } },
      { type: "event", status: null, event: "waiting", timestampMs: Date.now(), lastError: null, metadata: { path_id: "historical-path" } },
    ] }} basePath="/sq" />);
    const section = screen.getByRole("region", { name: "What this request is waiting for" });
    const builds = screen.getByRole("region", { name: "Observed builds" });
    expect(builds.textContent).toContain("Passed");
    expect(builds.textContent).toContain("historical-path");
    expect(section.textContent).not.toContain("historical-path");
    expect(within(section).getByRole("link", { name: "raw/id%" }).getAttribute("href"))
      .toBe("/sq/queue/demo-queue/request/raw/id%25");
    expect(within(section).getByRole("link", { name: "." }).getAttribute("href"))
      .toBe("/sq/queue/demo-queue/request/~.");
    expect(section.textContent).toContain("Batch batch-a: Landing");
    expect(section.textContent).toContain("Batch batch-b: Cancelling");
    expect(section.textContent).toContain("Snapshot as of");
    expect(section.textContent).toContain("not a landing estimate");
  });

  it("expires old evidence without starting a new data scheduler and preserves keyboard focus", () => {
    vi.useFakeTimers();
    vi.setSystemTime(request.receivedAtMs);
    const view = render(<RequestDetail model={waitingModel()} />);
    try {
      const link = screen.getByRole("link", { name: "raw/id%" });
      act(() => link.focus());
      expect(document.activeElement).toBe(link);
      act(() => vi.advanceTimersByTime(31_000));
      const section = screen.getByRole("region", { name: "What this request is waiting for" });
      expect(section.textContent).toContain("snapshot is stale");
      expect(screen.queryByRole("link", { name: "raw/id%" })).toBeNull();
      expect(document.activeElement).toBe(section);
    } finally {
      view.unmount();
      vi.useRealTimers();
    }
  });

  it("does not replay retained dependency identifiers when the current primary read fails", () => {
    const model = waitingModel();
    const view = render(<RequestDetailView result={{ ok: true, data: model }} />);
    view.rerender(<RequestDetailView result={{
      ok: false, error: { kind: "transient", title: "Unavailable", message: "Try again", retryable: true },
    }} />);
    expect(screen.getByRole("article", { name: `Request ${request.sqid}` })).toBeTruthy();
    expect(screen.getByRole("region", { name: "What this request is waiting for" }).textContent).toContain("snapshot is stale");
    expect(screen.queryByRole("link", { name: "raw/id%" })).toBeNull();
    expect(screen.queryByText("tested-path")).toBeNull();
  });

  it("hides dependency information after speculation and returns focus only if its focused link disappeared", () => {
    const model = waitingModel();
    const view = render(<RequestDetail model={model} />);
    act(() => screen.getByRole("link", { name: "raw/id%" }).focus());
    view.rerender(<RequestDetail model={{ ...model, request: { ...request, status: "landing" } }} />);
    expect(screen.queryByRole("region", { name: "What this request is waiting for" })).toBeNull();
    expect(document.activeElement).toBe(screen.getByRole("article", { name: `Request ${request.sqid}` }));
  });

  it("keeps unavailable distinct from a verified observation with no dependency wait", () => {
    const model = waitingModel();
    const view = render(<RequestDetail model={{ ...model, dependencyObservation: { state: "unavailable" } }} />);
    expect(screen.getByRole("region", { name: "What this request is waiting for" }).textContent).toContain("information is unavailable");
    expect(screen.queryByText(/No dependency wait was reported/)).toBeNull();
    view.rerender(<RequestDetail model={{ ...model, dependencyObservation: { state: "not_reported", observedAtMs: Date.now() } }} />);
    expect(screen.getByText(/No dependency wait was reported/)).toBeTruthy();
    expect(screen.queryByRole("link", { name: "raw/id%" })).toBeNull();
  });

  it("does not treat a fresh response between shared-clock ticks as future evidence", () => {
    vi.useFakeTimers();
    vi.setSystemTime(request.receivedAtMs);
    const model = waitingModel();
    const view = render(<RequestDetail model={model} />);
    try {
      act(() => vi.advanceTimersByTime(250));
      view.rerender(<RequestDetail model={{ ...model, dependencyObservation: { state: "not_reported", observedAtMs: Date.now() } }} />);
      expect(screen.getByText(/No dependency wait was reported/)).toBeTruthy();
      expect(screen.queryByText(/snapshot is stale/)).toBeNull();
    } finally {
      view.unmount();
      vi.useRealTimers();
    }
  });
});
