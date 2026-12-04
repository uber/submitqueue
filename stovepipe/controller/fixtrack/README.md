# Fix tracking

A fix report schedules one durable task per queue, executor ID, fix ID and report ID. Tracking observes existing work through the executor's optional `ReportTracker` capability. It never submits a repair or depends on the per-issue submission receipt being written. An observed outcome is a complete snapshot, including all change URLs known from that report, and does not imply the original issues were fixed.

While publication is pending, the controller durably saves progress and postpones that delivery with backoff from 30 seconds up to 15 minutes. The next check time survives redelivery. A terminal outcome stops polling that report, not later reports for the same fix; an unavailable tracker or exhausted pending-check budget produces an inconclusive outcome, not a failed fix. Storage and backend errors follow the host's retry classifier. Optimistic locking prevents a stale worker from overwriting progress.

A rejected task or exhausted infrastructure retry goes to the terminal reconciler, which stores `inconclusive` without calling the executor again. Dead-letter recovery preserves discovered links and never overwrites a terminal observation. Its storage retries are unlimited.

## Request history

`fix_submitted` records acceptance for an issue opening. `fix_available` is a separate immutable occurrence per request, executor, fix ID and canonical change URL. New associations read retained observations, and successful observation writes read retained associations. Both sides use the primary store and replay the same occurrence ID after interrupted writes. Terminal and dead-letter recovery replay the retained URLs without invoking the executor. The history timestamp is when availability was recorded for that request, not when the change was created. A dry run has no change links and emits no `fix_available` event.

Each report has an independent retry budget and outcome. The version guard covers all reports for the fix so concurrent workers cannot erase each other’s observations. All reports share the first verified observation of each change URL; redelivery and sibling reports cannot duplicate request history.
