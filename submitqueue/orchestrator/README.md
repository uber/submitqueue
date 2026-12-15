# SubmitQueue Orchestrator

The orchestrator runs the SubmitQueue land pipeline. Its complete consumed-stage and publish-only topology is declared in [`pipeline.go`](pipeline.go). It consumes SubmitQueue-owned internal topics, Runway-owned result topics, and the shared hook topic.

## Running a custom build runner

A deployment can build its own orchestrator command using [orchestrator.Run](../../service/submitqueue/orchestrator/run.go). Pass a context for shutdown and a constructor that receives the storage-backed changeset resolver and returns a `buildrunner.Factory`. The host calls the constructor once when it needs the default runner. The factory receives the queue name on each binding and owns its provider-specific settings and credentials.

Omit `defaults.buildRunner` to use the custom factory by default. Explicit build runner settings in the profiles file still select a built-in runner and follow normal per-queue inheritance. The [stock command](../../service/submitqueue/orchestrator/server/main.go) passes a nil constructor and uses the fake runner when the profile omits one.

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
