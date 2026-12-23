# Land Grouping

Sending several ready batches from one queue to Runway as a single merge, so a git-backed queue pushes them in one atomic push instead of one push per batch.

## Problem

Each landing batch gets its own Runway merge: `speculate` publishes the batch ID to `submitqueue-land` ([`finalize.go`](../../../submitqueue/orchestrator/controller/speculate/finalize.go)), and `land` sends a `MergeRequest` with that batch's requests ([`land.go`](../../../submitqueue/orchestrator/controller/land/land.go)). Ten unrelated batches that become ready during a merge cost ten fetch, apply and push cycles against the same tip, each of which can lose the race to the one before.

Runway already supports better. A `MergeRequest` is an ordered list of steps, and the git merger applies them all and pushes once, or pushes nothing ([`git_merger.go`](../../../runway/extension/merger/git/git_merger.go)). Nothing in the orchestrator puts more than one batch into a request.

## Decisions

### Only batches that are already landing are grouped

Grouping changes how batches merge, not which may merge. Speculation lands a batch only when its winning path's assumptions have settled ([`outcome.go`](../../../submitqueue/orchestrator/controller/speculate/outcome.go)), or when passed builds cover every outcome of its unsettled dependencies ([`bypass.go`](../../../submitqueue/orchestrator/controller/speculate/bypass.go)). So batches landing at the same time are either independent, which today land back to back with no combined build because dependency analysis found no overlap, or bypass-covered, built both with and without each other. Grouping adds no new assumption. A group puts every batch after the batches it depends on, using each batch's `Dependencies`, and breaks ties by ascending batch ID. The ID alone is not enough: dependencies are resolved in a later stage than IDs are minted, so a batch can depend on one with a higher ID.

A group also holds only batches that Runway can merge in one request. A batch with a `PROMOTE` request goes alone, because a promote must be the whole request, and all batches in a group use the same change provider. Land takes as many batches from the front of its order as fit together and holds the rest. A queue whose Runway default strategy is `PROMOTE` keeps a size of 1, because land sees only `DEFAULT`.

The batch stage, the speculation rules and Runway's wire contract do not change.

### One merge in flight per queue

`land` becomes a batch controller and its stage sets a batch limiter, so it receives several of one queue's ready batches per call ([consumer-batch.md](../consumer-batch.md)). A per-queue lane records the group in flight, if any:

1. Load the lane. If a group is in flight and contains a delivered batch, publish that group again and acknowledge those deliveries. Hold the rest for the queue's land wait, so batches that become ready during the merge wait in the queue and are fetched by one poll, up to the subscription's `BatchSize`.
2. Otherwise, acknowledge without merging any batch that is halted or no longer `Landing`, and report any malformed delivery as a failure keyed to its delivery ID. Cancel any batch whose request was cancelled while it waited.
3. Pick the batches that can share a group and hold the rest. Mint a group ID and create a `LandGroup` with the picked batch IDs in order.
4. Compare-and-swap the lane from idle to the group. If it is no longer idle, hold the deliveries; the losing group is never published.
5. Publish one `MergeRequest`: the group ID as its ID, every member request of every batch as its steps, each step ID the request ID. Acknowledge.

The group is persisted before it is published. Step 1's republish covers a crash between the swap and the publish: the unacknowledged deliveries come back, find themselves in the in-flight group and send it, instead of holding behind it forever. A republish of a group already sent is dropped by the queue's publish dedupe.

The cancel controller leaves a `Landing` batch alone, because today it has already been sent to Runway. A batch waiting for the lane has not, so land finishes the cancellation: it moves the batch to `Cancelling` and publishes it to `speculate`, as the cancel controller does for earlier states. A redelivery that finds the batch already `Cancelling` publishes it again. Once a batch is in a published group, its merge outcome stands, as today.

### The lane trades latency for fewer merge cycles

Today a ready batch is sent to Runway at once. With the lane, it waits for the running group's result to come back through landsignal, then for its own hold to expire, because a postponed message redelivers only after its delay ([consumer-hold.md](../consumer-hold.md)). Each group after the first pays up to one landsignal round trip plus one land wait, at any limit. A wait near the round trip keeps that small; a longer one collects larger groups. A queue whose merges rarely overlap gains nothing from a limit above 1.

### Group size and wait are per-queue settings

A new extension, `submitqueue/extension/landgroup`, gives a queue's group size and land wait. It is resolved through the orchestrator's `Profile` and configured in the existing `defaults` and `queues` sections ([`config.go`](../../../service/submitqueue/orchestrator/server/config.go)), not in `QueueConfig`, which is only a registry of queue names. The defaults are a size of 1 and a wait of one second. The land stage's batch limiter returns the size, and its subscription `BatchSize` must be at least the largest configured size.

### Group state is two key-addressed records

Two store contracts join the others in `submitqueue/extension/storage`, implemented under `submitqueue/orchestrator/extension/storage`. Both are read and written by primary key under optimistic locking ([key-value contract](../../../submitqueue/extension/storage/README.md#key-value-contract)):

- **LandGroup**, keyed by queue and group ID: the ordered batch IDs, a state (`landing`, `done`) and a version.
- **LandLane**, keyed by queue: the group in flight (empty when idle) and a version.

`done` groups are retained like batches, and a group that lost the lane swap is never referenced. Both are addressed by key, so a retention job can delete them without changing this design.

Group IDs come from the queue's existing `batch` counter, so a group ID never equals a batch ID. Runway keeps no store, and both the request on `runway-merge` and the result on `merge-signal` dedupe on the correlation ID alone ([`merge.go`](../../../runway/controller/merge/merge.go)). A group sharing an ID with an earlier batch, which a separate counter or the first batch's ID would allow, would be dropped as that batch's duplicate.

### What changes in Runway

Landsignal can fail the right batch only if the result names the failing step. The `Merger` contract already allows a failed result listing the steps that landed and the one that failed ([`merger.go`](../../../runway/extension/merger/merger.go)), and the GitHub merger provides it. The git merger returns only an error on a conflict, so Runway publishes FAILED with no steps. The git merger changes to return a result listing only the failing step and its reason. Steps it applied locally are left out, because nothing was pushed and a listed step with outputs means a landed one. Both mergers also name the step at fault when they reject a request before applying anything.

A request that Runway dead-letters may also have landed some steps, because the GitHub merger merges one at a time and retries can run out partway. Runway's dead-letter handler ([`dlq.go`](../../../runway/controller/dlq/dlq.go)) publishes FAILED with no steps today. It changes to ask the merger which steps are already on the target, and lists those with their outputs. The lookup is a new read-only `Merger` operation, so nothing is merged again. If it fails, the handler retries like any other dead letter instead of publishing a result that hides landed work. The git merger pushes once or not at all, so it never lands part of a group, and it reports none. If a push succeeds but its result is never published, the group still ends as `Failed`, as a single batch does today.

One merge message now carries several batches' work, so a merge can outlast the message's visibility timeout. Each lapse counts as an attempt, and enough of them would dead-letter a merge that is still running. Runway therefore extends the message's visibility for as long as the merge runs.

### Landsignal maps the result back to batches

Landsignal loads the group named by `MergeResult.id` and matches step results to batches by request ID. It applies one rule whichever merger produced the result:

- **All steps succeeded:** every batch becomes `Succeeded`.
- **FAILED with a failing step:** the batch with that step becomes `Failed`, batches whose steps all have outputs become `Succeeded`, and the rest go back to land. After a git failure no step has outputs, so every other batch goes back. The GitHub merger lands step by step, so the batches before the failure have outputs and succeed.
- **FAILED with no step to blame,** as Runway's own dead letters produce: batches whose steps all have outputs become `Succeeded`, and every other batch becomes `Failed`, since requeueing them could loop.

Landsignal writes the batch transitions, marks the group `done`, and releases the lane before it publishes. It fans out to `conclude` and `speculate` for terminal batches as today, and publishes the rest to `submitqueue-land` under an intent cause naming the group, so they are not dropped as duplicates of speculation's dispatch. A redelivery that finds the group `done` repeats the lane release and the publishes, so a crash after marking the group cannot leave the lane held. Repeating the release is safe because it applies only while the lane still names that group. Batches sent back were never applied to trunk, and Runway skips any change already there, so a retried GitHub prefix is harmless. GitHub queues get fewer Runway round trips from grouping, but still one merge per pull request.

### Dead letters end the group and release the lane

Two dead-letter handlers can find a group in flight. The landsignal DLQ receives a result that could not be processed. The land DLQ receives a batch whose group took the lane but whose `MergeRequest` may never have been published, in which case no result will ever come. Both reconcile the group the same way, to terminal states only, as the [DLQ rules](../../../submitqueue/orchestrator/controller/dlq/README.md) require: fail every batch still `Landing`, mark the group `done`, and release the lane. Neither publishes to land. A dead-lettered batch that is not in the lane's group is failed on its own, as today.

Every release is a compare-and-swap from that group's ID to idle, so a late or repeated release never frees a lane another group has taken. A result that arrives after dead-lettering does not change a terminal batch, as today. If the request had been published after all, its batches can be on trunk but marked `Failed`; that can already happen to one batch today, and grouping widens it to the group. Batches held behind the lane were not part of the dead-lettered work, and they land on their next wake-up.

Every group therefore ends through landsignal or one of these two handlers, including when Runway dead-letters the request, because Runway then publishes a FAILED result. What remains is a result that is lost outright, which blocks the queue's lands until an operator releases the lane, the same exposure as Stovepipe's per-queue gate ([process.md](../stovepipe/steps/process.md#per-queue-concurrency-gate)). Alert on the age of the lane's group and on both dead-letter queues.
