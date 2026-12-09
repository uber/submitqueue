# Fix tracking

A fix report schedules one durable task per queue, executor ID, fix ID and report ID. Tracking observes existing work through the executor's optional `ReportTracker` capability. It never submits a repair or depends on the per-issue submission receipt being written. An observed outcome is a complete snapshot, including all change URLs known from that report, and does not imply the original issues were fixed.

On a polling queue, while publication is pending, the controller durably saves progress and postpones that delivery with backoff from 30 seconds up to 15 minutes. The next check time survives redelivery. A terminal outcome stops polling that report, not later reports for the same fix; an unavailable tracker or exhausted pending-check budget produces an inconclusive outcome, not a failed fix. Storage and backend errors follow the host's retry classifier. Optimistic locking prevents a stale worker from overwriting progress.

On a manual-wake queue, the controller saves each observation, including any verified links, and acknowledges the delivery without a hold. The next backend phase calls `RecordFixReport` with the same fix ID, a distinct report ID and its own payload. Once the observation is stored, redelivery can repair missing history without calling the executor or reading queue configuration. Switching to polling does not reopen those phases; new reports use the new policy. A previously held polling delivery uses the configured policy when it next runs.

A rejected task or exhausted infrastructure retry goes to the terminal reconciler, which stores `inconclusive` for unfinished work without calling the executor again. Dead-letter recovery preserves discovered links and completed observations. Its storage retries are unlimited.

## Request history

`fix_submitted` records acceptance for an issue opening. `fix_available` is a separate immutable occurrence per request, executor, fix ID and canonical change URL. New associations read retained observations, and successful observation writes read retained associations. Both sides use the primary store and replay the same occurrence ID after interrupted writes. Terminal and dead-letter recovery replay the retained URLs without invoking the executor. The history timestamp is when availability was recorded for that request, not when the change was created. The materializer publishes `fix.available` after retaining the occurrence, with `queue`, `request_id`, and `request_log_id`. The retained log carries the fix identity, verified URL, and reuse flag. Delivery repair reuses the same hook ID and timestamp. A dry run has no change links and emits neither availability history nor a hook.

Each report has an independent retry budget and outcome. The version guard covers all reports for the fix so concurrent workers cannot erase each other’s observations. All reports share the first verified observation of each change URL; redelivery and sibling reports cannot duplicate request history.
