# Fix tracking

Stovepipe tracks three different facts: **the backend accepted work**, **a change is available for review**, and **the issue recovered**. Acceptance comes from the fixer's submission receipt. Availability comes from verifying a change against the backend. Recovery comes from later validation and issue tracking, not from a callback, a successful repair job, or a merged PR.

## From an issue opening to a reviewable change

| When | What Stovepipe retains | What the user sees |
|---|---|---|
| A registered executor accepts an issue opening | An `issue_repair` receipt with the executor's `fix_id`, and an association between that fix and the request. A fix can cover multiple openings or requests. | **Fix accepted** (`fix_submitted`), once per opening and executor. No link is promised. |
| The executor delivers `RecordFixReport` | An immutable report, then a fix-tracking task identifying that report. Without a callback, acceptance alone does not start polling. | No new public history entry. Once the report and request association both exist, the `fix.dispatched` hook announces receipt of tracking information, not that repair work has started. |
| The executor verifies a published or reused change | The first observation of its canonical URL, shared across all reports for the fix. | **Fix available** (`fix_available`), once per associated request, executor, fix and distinct URL. Other changes can still be pending. |

A callback can arrive before the submission receipt. The worker retains verified URLs even when no request is associated yet. Both sides write first, then read the other side: a new association checks for known URLs, and a new observation checks for associated requests. Replaying either step fills in missing history using the same event ID. It never rewrites **Fix accepted**. Read **Fix accepted** and **Fix available** through the [request history API](request-history-api.md). The `fix.dispatched` and `fix.available` hooks reference retained occurrences that service-local hook extensions can load from the request-log store. The per-opening `fix.submitted` hook is published from the retained submission log. It promises a durable repair receipt, not that the request-to-fix association is already visible.

The request association is for history fan-out, not issue attribution. Two issues in the same request can each have an acceptance receipt for the same fix, but the request shows each verified URL only once for that fix. A verified URL does not identify which of the fix's issues it addresses.

## Integrating a custom fixer

1. **Register and submit.** In host wiring, have `fixer.Factory.For` return a queue-local `Registration` with a stable ID and your `RepairExecutor`. Do not reuse that ID for another backend. `Submit` receives a batch and returns a `Submission` per accepted or deliberately skipped opening: return the backend run ID as `FixID`, or return a `SkipReason`, not both. Deduplicate backend submissions by issue opening across retries, even when the batch changes. If some items were accepted before an error, return their receipts alongside the error.
2. **Carry the run identity into each job.** A trusted callback producer calls [`RecordFixReport`](../../../api/stovepipe/proto/stovepipe.proto) with the same `queue`, `executor_id`, and `fix_id` and an executor-owned JSON object encoded in `payload_json` (at most 256 KiB). No request ID is needed. Omit `report_id` for a single report; use a stable occurrence ID for each additional report. Include the backend identifiers needed to resolve that occurrence in the payload. Retry an uncertain delivery with the same identity and serialized payload: whitespace is compacted, but object keys are not reordered. A different payload for the same occurrence returns `ALREADY_EXISTS`; progress is not reported by overwriting it.
3. **Verify, don't resubmit.** Implement the optional [`ReportTracker`](../../../stovepipe/extension/fixer/fixer.go) on the same registered executor. `ObserveFix` must be read-only and safe to repeat concurrently. Resolve the *specific* run or child job named by the report, not the latest change on a branch. Return `pending` while publication is outstanding, not an error. Include all verified canonical HTTP(S) links for that report in `ChangeURLs`, even while pending, and mark reused links in `ExistingChangeURLs`. A dry run has no verified change to return. Return a dependency error when the lookup itself fails.

For example, a formatter accepts two issues from one request under `fix_id=run-42`. Its dispatcher sends an unnamed report; its two workers report `job/17/completed` and `job/18/completed`, **both under `run-42`**. Worker 17 can finish before the dispatcher reports. If its output is not yet published, `ObserveFix` returns `pending`; when the backend links job 17 to PR 81, that request gets a link to PR 81 without waiting for job 18. If job 18 finds the same PR, history still shows one link. A different PR gets its own entry.

## Polling vs. reporting new phases

By default, the worker polls a pending report with backoff. If the backend sends a callback as each phase occurs, set `stages.fixTrack.manualWake: true` in the [queue configuration](../../../stovepipe/extension/queueconfig/README.md). The worker verifies each new report and saves any verified links, but does not schedule a poll. If no later callback arrives, Stovepipe does not discover later changes on its own.

For example, under `fix_id=run-42`, call `RecordFixReport` with `report_id=job/17/started` and `payload_json={"job_id":17}`. When the backend publishes the change, call the same RPC with `report_id=job/17/published` and `payload_json={"job_id":17,"change_id":81}`. `ObserveFix` receives the published phase's payload, not a merge with the earlier one. It verifies change 81 before the request shows a link. A retry repeats the same report ID and payload; it does not start another phase.

## Retry and deployment boundaries

Each report has its own poll budget and terminal outcome (`succeeded`, `failed`, `skipped`, or `inconclusive`). One terminal report does not close the fix to later reports. Progress for the fix is versioned together so concurrent reports cannot erase each other's verified links. An unavailable tracker or an exhausted automatic polling budget yields `inconclusive`; the [dead-letter worker](../../../stovepipe/controller/fixtrack/README.md) preserves verified links without calling the executor again.

The [reference host](../../../service/stovepipe/README.md) uses a no-op fixer and restricts the callback RPC to loopback. A custom host must authorize its executor workloads. Deploy the [storage schema](../../../stovepipe/extension/storage/README.md), RPC writers, and primary and dead-letter workers before enabling callbacks. In particular, drain workers that do not understand `report_id` before sending named reports: they interpret a named task as the unnamed report.
