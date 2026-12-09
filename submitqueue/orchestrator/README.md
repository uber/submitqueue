# SubmitQueue Orchestrator

The orchestrator runs the SubmitQueue land pipeline. Its complete consumed-stage and publish-only topology is declared in [`pipeline.go`](pipeline.go). It consumes SubmitQueue-owned internal topics, Runway-owned result topics, and the shared hook topic.

## Pipeline stages

The pipeline is queue-driven: each stage consumes one topic, advances one entity, and publishes to the next topic.

- **start** — receives `LandRequest` from the gateway, persists the `Request` entity, and emits `Started`.
- **cancel** — records cancellation intent and hands affected batches to speculation for best-effort cancellation.
- **validate** — checks for duplicates, resolves change metadata, and adapts the land request to Runway's `MergeRequest` on the `merge-conflict-check` topic.
- **landconflictsignal** — consumes `MergeResult` from Runway's `merge-conflict-check-signal`, fails the request on conflict, or forwards it to batching.
- **batch** — creates an inert batch attempt and hands it to dependency analysis.
- **dependency-analysis** — enrols requests, computes dependencies, and promotes the selected batch attempt.
- **speculate** — reconciles queue-wide path state, decides outcomes, and allocates speculative builds.
- **build** — triggers a CI build for a speculative path.
- **buildsignal** — polls or receives CI state, records the result, wakes `speculate`, and holds non-terminal deliveries until the next poll.
- **land** — adapts a batch to a committing `MergeRequest` on Runway's `runway-merge` topic.
- **landsignal** — consumes `MergeResult` from Runway's `merge-signal`, correlates the land result, and fans out to `conclude` and back to `speculate`.
- **conclude** — maps the terminal batch state to the request states.
- **submitqueue-hook** — dispatches lifecycle hook events to configured integrations.
- **DLQ reconcilers** — one per primary consumed topic, driving stuck requests/batches to a conservative terminal `failed` state.

The orchestrator publishes request-log entries to `log`, but does not consume or persist them; the gateway owns that stage. It also adapts SubmitQueue's land terminology to full cross-service requests on Runway's merge-conflict-check and merge topics.

## Dependency observations

After a successful speculation run and its ordinary handoffs, the controller collects committed batch facts for the trigger and at most three existing snapshot slots. It reads each selected head, path set and at most sixteen dependencies twice, with matching versions, and reuses the planner's wait/landability/bypass predicates. Four collection attempts add at most 144 point reads and four log publications per run, independent of the number of requests in a head batch. Context and cancellation come from the delivery; there is no separate observation timeout.

The private log field carries a complete bounded wait, clear or unavailable observation, including resolved dependency versions. The safe legacy envelope contains no prerequisite metadata. A Speculating admission log includes the expected committed batch version alongside its batch ID so that gateway readers can verify membership against that exact source generation without calling the orchestrator.

An observation publish error follows the existing shared-bus primary retry policy; it never accesses a UI store. The trigger is always a candidate on retry, but passive slot order is unspecified and a passive head may not be selected again. A pre-transition recovery signal is not an unconditional post-transition observation guarantee. Missing, unselected or unverifiable evidence can expire or remain unavailable; this is not fair refresh, an atomic view or guaranteed delivery after retry exhaustion. No heartbeat, outbox, new counter or workflow-restart exception is introduced. Existing history-event publication before state writes is unchanged.
