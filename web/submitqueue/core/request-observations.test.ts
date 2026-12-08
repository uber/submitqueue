import { describe, expect, it } from "vitest";
import type { HistoryEventModel, RequestSummaryModel } from "../entity/request.js";
import { observedBuildAttempts, recordedCancellation, requestDiagnosis } from "./request-observations.js";

const request: RequestSummaryModel = {
  queue: "queue", sqid: "opaque/id", status: "error", changeUris: [], receivedAtMs: 1, updatedAtMs: 2, lastError: "Recorded error", metadata: {},
};
const occurrence = (event: string, metadata: Record<string, string>, timestampMs = 1): HistoryEventModel =>
  ({ type: "event", status: null, event, timestampMs, lastError: null, metadata });

describe("request diagnosis", () => {
  it.each([
    ["duplicate", "Duplicate request"],
    ["validation_rejected", "Validation rejected"],
    ["build_failed", "Build verification failed"],
    ["merge_conflict", "Merge conflict"],
    ["land_failed", "Could not land"],
    ["internal_error", "Processing error"],
    ["future_category", "Unclassified error"],
    ["__proto__", "Unclassified error"],
  ])("uses only the recorded failure category %s", (failure_category, title) => {
    expect(requestDiagnosis({ ...request, metadata: { failure_category } })?.title).toBe(title);
  });

  it("does not infer a category from the error text or diagnose a non-error request", () => {
    expect(requestDiagnosis({ ...request, lastError: "build failed: merge conflict" })?.title).toBe("Unclassified error");
    expect(requestDiagnosis({ ...request, status: "landed", metadata: { failure_category: "duplicate" } })).toBeNull();
  });

  it("keeps duplicate identifiers opaque and conflicting paths unmodified", () => {
    expect(requestDiagnosis({ ...request, metadata: { failure_category: "duplicate", duplicate_of: "other/id%2" } })?.duplicateOf).toBe("other/id%2");
    expect(requestDiagnosis({ ...request, metadata: { failure_category: "merge_conflict", conflicting_files: "dir/a file\nline%/b\n" } })?.conflictingFiles)
      .toEqual(["dir/a file", "line%/b"]);
    expect(requestDiagnosis(request)?.duplicateOf).toBeNull();
  });
});

describe("observed build attempts", () => {
  it("groups recorded observations by batch and build, preserving distinct attempts and batches", () => {
    const metadata = { batch_id: "batch", path_id: "path", attempt: "1", build_id: "build" };
    const attempts = observedBuildAttempts([
      occurrence("building", metadata, 3),
      occurrence("built", { ...metadata, build_url: "https://ci.example/build" }, 5),
      occurrence("building", { ...metadata, attempt: "2", build_id: "build2" }, 6),
      occurrence("building", { ...metadata, batch_id: "other-batch" }, 7),
    ]);
    expect(attempts).toHaveLength(3);
    expect(attempts[0]).toMatchObject({ buildID: "build", observedAtMs: 3, outcome: "passed", buildURL: "https://ci.example/build" });
    expect(attempts.slice(1).map(item => item.outcome)).toEqual([null, null]);
  });

  it("does not convert request failures or unrelated events into attempt outcomes", () => {
    expect(observedBuildAttempts([
      occurrence("building", { build_id: "build", build_url: "https://ci.example/1" }),
      { ...occurrence("", { build_id: "build" }), type: "status", status: "error", event: null },
      occurrence("waiting", { path_id: "path" }),
      occurrence("invalidated", { path_id: "path" }),
      occurrence("future_build_outcome", { build_id: "future-outcome" }),
    ])).toMatchObject([{ buildID: "build", outcome: null }]);
  });

  it.each([
    ["built", "passed"], ["build_failed", "failed"], ["build_cancelled", "cancelled"],
  ])("retains the %s outcome when events arrive out of order without mutating its inputs", (event, outcome) => {
    const events = [
      occurrence(event, { build_id: "build" }, 5),
      occurrence("building", { build_id: "build" }, 2),
      occurrence(event, { build_id: "build" }, 5),
    ];
    const original = structuredClone(events);
    expect(observedBuildAttempts(events)).toMatchObject([{ outcome, observedAtMs: 2 }]);
    expect(events).toEqual(original);
  });

  it("keeps outcomes separate for multiple attempts of the same path and accepts terminal-only observations", () => {
    const metadata = { batch_id: "batch", path_id: "path" };
    expect(observedBuildAttempts([
      occurrence("built", { ...metadata, attempt: "1", build_id: "passed-build" }, 1),
      occurrence("build_failed", { ...metadata, attempt: "2", build_id: "failed-build", build_url: "https://ci.example/failed" }, 2),
      occurrence("build_cancelled", { ...metadata, attempt: "3", build_id: "cancelled-build" }, 3),
      occurrence("building", { ...metadata, attempt: "4", build_id: "old-build" }, 4),
    ])).toMatchObject([
      { buildID: "passed-build", outcome: "passed" },
      { buildID: "failed-build", outcome: "failed", buildURL: "https://ci.example/failed" },
      { buildID: "cancelled-build", outcome: "cancelled", buildURL: null },
      { buildID: "old-build", outcome: null },
    ]);
  });

  it.each([
    ["built", "build_failed"], ["build_failed", "built"], ["build_cancelled", "build_failed"],
  ])("does not choose an outcome when %s and %s disagree", (first, second) => {
    expect(observedBuildAttempts([
      occurrence(first, { build_id: "build" }, 3),
      occurrence(second, { build_id: "build" }, 2),
      occurrence("building", { build_id: "build" }, 1),
      occurrence(first, { build_id: "build" }, 3),
    ])).toMatchObject([{ outcome: "conflicting" }]);
  });

  it("uses a complete path/attempt identity without a build ID, but never joins unidentified events", () => {
    const events = [
      occurrence("building", { batch_id: "batch", path_id: "path", attempt: "1" }),
      occurrence("built", { batch_id: "batch", path_id: "path", attempt: "1" }, 2),
      occurrence("building", { path_id: "path" }),
      occurrence("built", { path_id: "path" }),
    ];
    expect(observedBuildAttempts(events).map(item => item.outcome)).toEqual(["passed", null, "passed"]);
  });

  it.each(["javascript:alert(1)", "data:text/html,unsafe", "//ci.example/1", "/build/1", "https://user:secret@ci.example/1", "not a URL", ""])("rejects an unsafe or missing CI URL: %s", build_url => {
    expect(observedBuildAttempts([occurrence("building", { build_id: "id", build_url })])[0]?.buildURL).toBeNull();
  });

  it.each(["https://ci.example/1?a=2#log", "http://localhost:1234/build/1"])("retains a genuine HTTP(S) CI URL: %s", build_url => {
    expect(observedBuildAttempts([occurrence("built", { build_id: "id", build_url })])[0]?.buildURL).toBe(build_url);
  });
});

it("uses the latest recorded cancellation intent without inferring an actor", () => {
  const earlier: HistoryEventModel = { ...occurrence("", { reason: "Earlier" }, 1), type: "status", status: "cancelling", event: null };
  const latest = { ...earlier, timestampMs: 4, metadata: { reason: "Do not land" } };
  expect(recordedCancellation([latest, earlier])).toEqual(latest);
  expect(recordedCancellation([])).toBeNull();
});
