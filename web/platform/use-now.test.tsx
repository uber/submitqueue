import { act, cleanup, render, screen } from "./test/rtl.js";
import { afterEach, beforeEach, expect, it, vi } from "vitest";
import { useNow } from "./use-now.js";

const selectSecond = (nowMs: number) => Math.floor(nowMs / 1_000);
const selectMinute = (nowMs: number) => Math.floor(nowMs / 60_000);

function Seconds({ onRender }: { onRender?: () => void }) {
  onRender?.();
  return <span data-testid="seconds">{String(useNow(selectSecond))}</span>;
}

function Minutes({ onRender }: { onRender: () => void }) {
  onRender();
  return <span data-testid="minutes">{String(useNow(selectMinute))}</span>;
}

function setVisibility(state: "visible" | "hidden") {
  vi.spyOn(document, "visibilityState", "get").mockReturnValue(state);
  document.dispatchEvent(new Event("visibilitychange"));
}

beforeEach(() => {
  vi.useFakeTimers();
  vi.setSystemTime(new Date("2026-01-01T00:00:00.000Z"));
});

afterEach(() => {
  cleanup();
  vi.useRealTimers();
  vi.restoreAllMocks();
});

it("advances every second", () => {
  render(<Seconds />);
  const start = Number(screen.getByTestId("seconds").textContent);
  act(() => { vi.advanceTimersByTime(3_000); });
  expect(Number(screen.getByTestId("seconds").textContent)).toBe(start + 3);
});

it("shares one timer between callers and clears it after the last unmounts", () => {
  const first = render(<Seconds />);
  const second = render(<Seconds />);
  expect(vi.getTimerCount()).toBe(1);
  first.unmount();
  expect(vi.getTimerCount()).toBe(1);
  second.unmount();
  expect(vi.getTimerCount()).toBe(0);
});

it("re-renders a caller only when its selected value changes", () => {
  const renders = vi.fn();
  render(<Minutes onRender={renders} />);
  const initial = renders.mock.calls.length;
  act(() => { vi.advanceTimersByTime(30_000); });
  expect(renders.mock.calls.length).toBe(initial);
  act(() => { vi.advanceTimersByTime(30_000); });
  expect(renders.mock.calls.length).toBeGreaterThan(initial);
});

it("pauses while the document is hidden and catches up when it is visible again", () => {
  render(<Seconds />);
  const start = Number(screen.getByTestId("seconds").textContent);
  act(() => { setVisibility("hidden"); });
  expect(vi.getTimerCount()).toBe(0);
  act(() => { vi.advanceTimersByTime(60_000); });
  expect(Number(screen.getByTestId("seconds").textContent)).toBe(start);
  act(() => { setVisibility("visible"); });
  expect(Number(screen.getByTestId("seconds").textContent)).toBe(start + 60);
  expect(vi.getTimerCount()).toBe(1);
});
