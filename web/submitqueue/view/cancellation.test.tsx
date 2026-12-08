import { act, fireEvent, render, screen } from "../../platform/test/rtl.js";
import { expect, it, vi } from "vitest";
import { WebNavigationProvider } from "@submitqueue/web-platform";
import { RequestCancellationControl, RequestCancellationProvider } from "./cancellation.js";
import { WebApp } from "./web-app.js";
import type { RequestCancellation, RequestCancellationResult } from "../entity/cancellation.js";
import type { RequestSummaryModel } from "../entity/request.js";

const request: RequestSummaryModel = {
  queue: "demo-queue", sqid: "opaque/%/..", status: "speculating", changeUris: [],
  receivedAtMs: 0, updatedAtMs: null, lastError: null, metadata: {},
};

function control(cancel: RequestCancellation, status = request.status, current = true) {
  return <RequestCancellationProvider requestCancellation={cancel}>
    <RequestCancellationControl request={{ ...request, status }} current={current} />
  </RequestCancellationProvider>;
}

it("stays read-only without a host mutation transport", () => {
  render(<RequestCancellationControl request={request} current />);
  expect(screen.queryByRole("button", { name: "Request cancellation" })).toBeNull();
});

it.each(["cancelled", "landed", "error", "landing", "future-status"])("does not offer cancellation for %s", status => {
  render(control(vi.fn(), status));
  expect(screen.queryByRole("button", { name: "Request cancellation" })).toBeNull();
});

it("allows an explicit confirmed retry on a fresh cancelling view without treating intent as its outcome", async () => {
  const cancel = vi.fn().mockResolvedValue({ kind: "requested" });
  render(control(cancel, "cancelling"));
  expect(screen.getByText(/intent is already recorded, but the outcome is not confirmed/)).toBeTruthy();
  expect(cancel).not.toHaveBeenCalled();
  fireEvent.click(screen.getByRole("button", { name: "Request cancellation again" }));
  expect(cancel).not.toHaveBeenCalled();
  await act(async () => { fireEvent.click(screen.getByRole("button", { name: "Confirm cancellation request" })); });
  expect(cancel).toHaveBeenCalledExactlyOnceWith({ queue: request.queue, sqid: request.sqid });
  expect(screen.getByRole("status").textContent).toContain("Cancellation requested, not confirmed");
});

it("requires confirmation explaining whole-batch effects, freeze and race-to-land, with a safe way out", () => {
  const cancel = vi.fn();
  render(control(cancel));
  fireEvent.click(screen.getByRole("button", { name: "Request cancellation" }));
  expect(screen.getByText(/entire batch, including other requests/)).toBeTruthy();
  expect(screen.getByText(/queue freeze can delay it, external CI may continue/)).toBeTruthy();
  expect(screen.getByText(/work may still land/)).toBeTruthy();
  expect(screen.getByRole("button", { name: "Keep request" })).toHaveFocus();
  fireEvent.click(screen.getByRole("button", { name: "Keep request" }));
  expect(cancel).not.toHaveBeenCalled();
  expect(screen.queryByRole("button", { name: "Confirm cancellation request" })).toBeNull();
});

it("guards duplicate clicks while pending and never changes the recorded status to cancelled", async () => {
  let resolve!: (result: RequestCancellationResult) => void;
  const cancel = vi.fn(() => new Promise<RequestCancellationResult>(done => { resolve = done; }));
  render(control(cancel));
  fireEvent.click(screen.getByRole("button", { name: "Request cancellation" }));
  const confirm = screen.getByRole("button", { name: "Confirm cancellation request" });
  fireEvent.click(confirm);
  fireEvent.click(confirm);
  expect(cancel).toHaveBeenCalledExactlyOnceWith({ queue: request.queue, sqid: request.sqid });
  expect(screen.getByRole("status").textContent).toContain("Sending cancellation request");
  await act(async () => { resolve({ kind: "requested" }); });
  expect(screen.getByRole("status").textContent).toContain("Cancellation requested, not confirmed");
  expect(screen.queryByRole("button", { name: "Request cancellation" })).toBeNull();
});

it("does not offer a write on a retained stale snapshot", () => {
  render(control(vi.fn(), request.status, false));
  expect(screen.getByRole("button", { name: "Request cancellation" })).toBeDisabled();
});

it("fences a confirmation if a refresh changes the current request to landing", () => {
  const cancel = vi.fn();
  const { rerender } = render(control(cancel));
  fireEvent.click(screen.getByRole("button", { name: "Request cancellation" }));
  rerender(control(cancel, "landing"));
  expect(screen.queryByRole("button", { name: "Confirm cancellation request" })).toBeNull();
  expect(cancel).not.toHaveBeenCalled();
});

it("reports a lost response as ambiguous and only reads on Check status, with no automatic retry or polling", async () => {
  const cancel = vi.fn().mockRejectedValue(new Error("lost HTTP response"));
  const refresh = vi.fn().mockResolvedValue(undefined);
  render(<WebNavigationProvider value={{ refresh }}>
    <WebApp model={{ key: "request", title: "Request", refresh: { terminal: false, transientFailureCount: 0, refreshHref: null } }}>
      {control(cancel)}
    </WebApp>
  </WebNavigationProvider>);
  fireEvent.click(screen.getByRole("button", { name: "Request cancellation" }));
  await act(async () => { fireEvent.click(screen.getByRole("button", { name: "Confirm cancellation request" })); });
  expect(screen.getByRole("status").textContent).toContain("Intent may already be recorded");
  expect(refresh).not.toHaveBeenCalled();
  await act(async () => { fireEvent.click(screen.getByRole("button", { name: "Check status" })); });
  expect(refresh).toHaveBeenCalledTimes(1);
  expect(cancel).toHaveBeenCalledTimes(1);
});
