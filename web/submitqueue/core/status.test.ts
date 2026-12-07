import { describe, expect, it } from "vitest";
import { filterableRequestStatuses, isTerminalStatus, knownRequestStatuses, requestStatusPresets, selectedRequestStatusPreset, statusDisplay } from "./status";

describe("request status display", () => {
  it.each(["landed", "error", "cancelled"])("marks %s terminal", (status) => {
    expect(isTerminalStatus(status)).toBe(true);
  });

  it.each(["accepted", "validating", "speculating", "landing", "cancelling"])(
    "keeps %s active",
    (status) => {
      expect(isTerminalStatus(status)).toBe(false);
    },
  );

  it("renders newly-added statuses with a readable fallback", () => {
    expect(statusDisplay("waiting_for_owner")).toEqual({
      label: "Waiting For Owner",
      tone: "neutral",
      terminal: false,
    });
    expect(knownRequestStatuses).toContain("landed");
  });

  it("separates active intent from terminal outcomes without exposing internal accepting receipts", () => {
    const active = requestStatusPresets.find(preset => preset.label === "Active")!.statuses;
    const completed = requestStatusPresets.find(preset => preset.label === "Completed")!.statuses;
    expect(active).toContain("accepted");
    expect(active).toContain("cancelling");
    expect(active.every(status => !isTerminalStatus(status))).toBe(true);
    expect(completed).toEqual(["cancelled", "error", "landed"]);
    expect(filterableRequestStatuses).not.toContain("accepting");
    expect(active).not.toContain("accepting");
  });

  it("recognizes named views regardless of order and leaves custom or future statuses unclassified", () => {
    expect(selectedRequestStatusPreset(["landed", "cancelled", "error", "landed"])).toBe("Completed");
    expect(selectedRequestStatusPreset([])).toBe("All");
    expect(requestStatusPresets.find(preset => preset.label === "All")!.statuses).toEqual([]);
    expect(selectedRequestStatusPreset(["landed"])).toBeNull();
    expect(selectedRequestStatusPreset(["waiting_for_owner"])).toBeNull();
  });
});
