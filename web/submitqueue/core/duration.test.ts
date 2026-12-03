import { describe, expect, it } from "vitest";
import type { RequestSummaryModel } from "../entity/index.js";
import { formatElapsed, quantizeElapsed, requestDurationMs } from "./duration";

const received = 1_700_000_000_000;

function summary(status: string, updatedAtMs: number | null): RequestSummaryModel {
  return { sqid: "q/1", queue: "q", changeUris: [], receivedAtMs: received, updatedAtMs, status, lastError: null, metadata: {} };
}

describe("formatElapsed", () => {
  it.each([
    [-5_000, "0s"],
    [45_000, "45s"],
    [185_000, "3m 05s"],
    [7_800_000, "2h 10m"],
    [356_400_000, "4d 3h"],
  ])("formats %d ms as %s", (ms, expected) => {
    expect(formatElapsed(ms)).toBe(expected);
  });
});

describe("quantizeElapsed", () => {
  it.each([
    [-1, 0],
    [59_999, 59_000],
    [3_599_999, 3_599_000],
    [3_659_999, 3_600_000],
    [86_399_999, 86_340_000],
    [93_599_999, 90_000_000],
  ])("rounds %d ms down to %d", (ms, expected) => {
    expect(quantizeElapsed(ms)).toBe(expected);
  });

  it.each([5_000, 185_000, 7_800_000, 356_400_000])("keeps the displayed text for %d ms", (ms) => {
    expect(formatElapsed(quantizeElapsed(ms))).toBe(formatElapsed(ms));
  });
});

describe("requestDurationMs", () => {
  it.each([
    ["active request runs to now", summary("speculating", received + 5_000), received + 90_000, 90_000],
    ["active request ignores its update time", summary("validating", null), received + 1_000, 1_000],
    ["clock skew never goes negative for an active request", summary("accepted", null), received - 3_000, 0],
    ["landed request stops at its update time", summary("landed", received + 65_000), received + 999_000, 65_000],
    ["cancelled request stops at its update time", summary("cancelled", received + 2_000), received + 999_000, 2_000],
    ["errored request stops at its update time", summary("error", received + 7_000), received + 999_000, 7_000],
    ["terminal update before receipt clamps to zero", summary("landed", received - 1_000), received, 0],
    ["terminal request without an update time has no duration", summary("landed", null), received + 999_000, null],
    ["unrecognized status is treated as active", summary("waiting_for_owner", received + 1_000), received + 4_000, 4_000],
  ])("%s", (_name, request, nowMs, expected) => {
    expect(requestDurationMs(request, nowMs)).toBe(expected);
  });
});
