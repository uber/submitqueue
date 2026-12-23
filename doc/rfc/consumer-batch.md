# Consumer Batch

A second controller interface, `BatchController`, that receives several deliveries from one partition in a single call. Existing controllers are unchanged, and the consumer keeps one processing path for both.

## Problem

The subscriber already fetches up to `SubscriptionConfig.BatchSize` messages per poll ([`subscriber.go`](../../platform/extension/messagequeue/mysql/subscriber.go)), but the consumer calls `Process` once per delivery ([`consumer.go`](../../platform/consumer/consumer.go)). A controller never sees what is buffered behind the delivery in front of it.

Some stages need that backlog. SubmitQueue land wants to send several ready batches to Runway as one merge ([land-grouping.md](submitqueue/land-grouping.md)). Stovepipe `process` could supersede every buffered intermediate head in one call ([process.md](stovepipe/steps/process.md#batch-consume)). Without batches, coalescing means a side table written per message and flushed later.

## Decisions

### Two controller interfaces, one consumer path

`Controller` is unchanged. `BatchController` has the same `Name`, `TopicKey` and `ConsumerGroup`, and `ProcessBatch` in place of `Process`. `ProcessBatch` takes a non-empty slice of deliveries from one partition, in partition order. It returns failures keyed by delivery ID, plus an optional error that applies to the whole batch.

The consumer runs one path for both kinds, so a change to delivery handling is made and tested once. `Register` wraps a `Controller` in an unexported adapter whose `ProcessBatch` calls `Process` on its single delivery and returns that error for the whole batch. `RegisterBatch` takes a `BatchController` as is. From there every controller goes through the same steps:

1. Form the batch.
2. Run the gate on each delivery.
3. Call `ProcessBatch`.
4. Settle each delivery's outcome.

Step 4 is today's per-delivery handling (classification, ack, requeue, reject, postpone, logs and counters), moved unchanged into one function.

### Only a batch controller receives more than one delivery

`pipeline.Stage` gains `NewBatch` next to `New`, and an optional batch limiter that returns the largest batch for a tenant. `Construct` refuses a stage that declares both constructors or neither, and a limiter on a stage built with `New`. A plain controller therefore always receives exactly one delivery. The interface a controller implements says whether it handles batches, and wiring alone decides how large they are.

### How a batch forms

The worker takes the first delivery, asks the stage's limiter for that delivery's tenant (a partition has one tenant), and takes up to `limit − 1` more from the same poll and anything already buffered behind it. The subscriber prepares all of a poll's deliveries before it sends the first, and marks the last one, so the worker knows whether more are on the way. Without the mark, an idle worker would take the first delivery before the second was sent, and nearly every batch would hold one. The worker never waits for a later poll. A backend that does not poll marks every delivery as last. A message whose visibility lapsed while buffered can be fetched twice, so the worker skips a delivery whose ID is already in the batch, and the copy it kept settles the message. IDs are therefore unique within a batch. A gated delivery drops out of the batch. If none remain, `ProcessBatch` is not called. A limiter failure falls back to 1 and is counted.

The subscription's `BatchSize` bounds the batch, because only fetched deliveries are buffered. `pipeline.Stage` gains an optional subscription override so a batching stage can raise it. A larger tenant limit is clamped and counted. Deliveries in a batch can come from different polls, so the controller must finish before the earliest visibility timeout or extend it.

### Outcomes

Each delivery's outcome is the first of these that applies:

1. Its entry in the returned failures.
2. The batch-wide error.
3. Its recorded hold.
4. Acknowledge.

Each failure is classified by the error processor and counts against that delivery's own attempts. A failure keyed to an ID that was not in the batch is a controller bug: it is logged, counted and ignored.

A batch-wide error reaches every delivery without its own entry. A retryable one requeues them all, and each spends an attempt. A non-retryable one rejects them all to the dead-letter queue. So a batch controller returns a batch-wide error only for a retryable failure the whole batch shares, such as an unreachable store, and keys every other failure to its delivery.

### Failures and redeliveries

For a batch of messages 1 to 5 where 3 fails:

| How the controller reports it | 3 | 1, 2, 4, 5 |
|---|---|---|
| Failure keyed to 3 | Requeued if retryable, rejected if not; spends its own attempt | Acknowledged |
| Retryable batch-wide error | Requeued; spends an attempt | Requeued; each spends an attempt, and any already handled is processed again |
| Non-retryable batch-wide error | Rejected to the dead-letter queue | Rejected to the dead-letter queue |

Batching does not change how a failure affects order; the subscription's `BatchSize` does. Each poll fetches at most `BatchSize` messages above the acknowledged watermark, and the watermark never passes an unacknowledged message. Within that window, later messages flow past a requeued one ([sql-queue-rfc.md](sql-queue-rfc.md#non-blocking-nack)), so up to `BatchSize − 1` of them can be processed before it returns. With a `BatchSize` of 1, a failed message blocks its partition until it is acknowledged or dead-lettered. A stage that raises `BatchSize` to batch must tolerate the wider window.

A hold stops the window instead: later messages stay unfetched until it expires ([consumer-hold.md](consumer-hold.md)). It is a best-effort barrier, because deliveries already buffered beyond the held batch still arrive. Holding every delivery in a batch is how a batch controller lets a backlog build up while it waits. The worker postpones a held batch from last to first, so with equal delays the first message, which is the barrier, expires last. The next poll then finds the whole held batch ready, along with later messages that fit in the window.

## Rejected

- **Changing `Process` to take a slice.** One interface, but it breaks the public `Controller` API and rewrites every controller and its tests, for no gain to the stages that never batch. The type would also no longer say whether a controller handles more than one delivery.
- **Adding `ProcessBatch` to the existing `Controller`.** If it is required, every controller implements a method most never use. If it is optional, the consumer has to detect it at runtime, and a batching controller still carries a `Process` that is never called.
