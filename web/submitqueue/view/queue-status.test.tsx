import { render, screen, within } from "../../platform/test/rtl.js";
import { describe, expect, it } from "vitest";
import { QueuePauseNotice } from "./components.js";

const snapshot = {
  kind: "observed" as const, queue: "demo-queue", rejectLands: false, freezeProcessing: false, observedAtMs: 1_700_000_000_000,
};

describe("queue pause notice", () => {
  it.each([
    { rejectLands: true, freezeProcessing: false, title: "Queue is draining", text: "Accepted requests may continue processing." },
    { rejectLands: false, freezeProcessing: true, title: "Queue is on hold", text: "New submissions are allowed." },
    { rejectLands: true, freezeProcessing: true, title: "Queue is paused", text: "New submissions are paused." },
  ])("explains $title without a reason or ETA", ({ rejectLands, freezeProcessing, title, text }) => {
    render(<QueuePauseNotice status={{ ...snapshot, rejectLands, freezeProcessing }} />);
    const notice = screen.getByRole("region", { name: "Queue status" });
    expect(within(notice).getByRole("heading", { name: title })).toBeTruthy();
    expect(notice.textContent).toContain(text);
    expect(notice.textContent).toContain("Status read");
    if (freezeProcessing) {
      expect(notice.textContent).toContain("Cancellation requests may wait");
      expect(notice.textContent).toContain("builds already running may continue");
    }
    expect(notice.querySelector("time")?.getAttribute("datetime")).toBe("2023-11-14T22:13:20.000Z");
    expect(screen.queryByRole("alert")).toBeNull();
  });

  it("shows a running observation without a pause alarm", () => {
    render(<QueuePauseNotice status={snapshot} />);
    expect(screen.getByRole("region", { name: "Queue status" }).textContent).toContain("Submissions and queue processing are not paused.");
    expect(screen.queryByRole("heading")).toBeNull();
    expect(screen.queryByRole("alert")).toBeNull();
  });

  it("replaces a formerly successful observation with unavailable, not running or an old pause claim", () => {
    const view = render(<QueuePauseNotice status={{ ...snapshot, rejectLands: true, freezeProcessing: true }} />);
    view.rerender(<QueuePauseNotice status={{ kind: "unavailable", queue: snapshot.queue }} />);
    expect(screen.getByRole("heading", { name: "Queue status unavailable" })).toBeTruthy();
    expect(screen.queryByText("Queue is paused")).toBeNull();
    expect(screen.queryByText("Submissions and queue processing are not paused.")).toBeNull();
    expect(screen.queryByText("Status read")).toBeNull();
  });

  it("describes an unsupported gateway without claiming its queue is running", () => {
    render(<QueuePauseNotice status={{ kind: "unsupported", queue: snapshot.queue }} />);
    expect(screen.getByText("This server does not report whether the queue is paused.")).toBeTruthy();
    expect(screen.queryByText("Submissions and queue processing are not paused.")).toBeNull();
  });

  it("has no queue-status view when no read applies", () => {
    const view = render(<QueuePauseNotice status={null} />);
    expect(view.container.textContent).toBe("");
  });
});
