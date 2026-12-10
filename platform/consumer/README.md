# Consumer

The consumer package orchestrates queue message processing. It manages subscription lifecycle, message consumption, ack/nack, and graceful shutdown.

## Architecture

```
Consumer
  ├── Controller A (topic: "request")
  │     └── consumeLoop
  │           ├── processPartition("part-1")  ← serial per partition
  │           ├── processPartition("part-2")
  │           └── processPartition("part-3")
  └── Controller B (topic: "build")
        └── consumeLoop
              └── processPartition("part-1")
```

The consumer spawns one `consumeLoop` goroutine per controller. Each `consumeLoop` dispatches deliveries to per-partition goroutines, preserving ordering within each partition while processing different partitions in parallel.

## Interfaces

### Consumer

The top-level orchestrator. Register controllers, start consuming, and stop gracefully.

```go
registry, _ := consumer.NewTopicRegistry([]consumer.TopicConfig{
    {Key: topickey.TopicKeyStart, Name: "request", Queue: q, Subscription: subConfig},
})

c := consumer.New(logger, scope, registry,
    errs.NewClassifierProcessor(
        genericerrs.Classifier,
        mysqlerrs.Classifier,
    ),
)

c.Register(myController)
c.Start(ctx)

// On shutdown:
if err := c.Stop(30000); err != nil {
    logger.Errorw("consumer stop error", "error", err)
}
```

The fourth argument is the `errs.ErrorProcessor` the consumer runs over every non-nil controller error before deciding ack/nack/reject. See `platform/errs/README.md` for the contract; in short, a primary pipeline consumer takes `errs.NewClassifierProcessor(...)` with the project's standard classifiers, and a DLQ-reconciliation consumer takes `errs.AlwaysRetryableProcessor`.

### Controller

Business logic for processing queue messages. Implement this interface to handle deliveries for a specific topic.

```go
type Controller interface {
    Process(ctx context.Context, delivery Delivery) error
    Name() string
    TopicKey() TopicKey
    ConsumerGroup() string
}
```

### Delivery

A restricted view of a queue delivery exposed to controllers. Hides Ack/Nack/Reject (handled automatically by Consumer) while exposing message data, `ExtendVisibilityTimeout`, and `Hold`.

## TopicRegistry

The `TopicRegistry` maps topic keys to queue backends, topic names, and subscription configs. This decouples controllers from infrastructure wiring.

```go
registry, _ := consumer.NewTopicRegistry([]consumer.TopicConfig{
    {
        Key:          topickey.TopicKeyStart,
        Name:         "request",
        Queue:        q,
        Subscription: extqueue.DefaultSubscriptionConfig("worker-1", "orchestrator"),
    },
    {
        Key:   topickey.TopicKeyBuild,
        Name:  "build",
        Queue: q,
        // No Subscription — publish-only topic
    },
})
```

**Topic keys** are fixed identifiers for pipeline stages (e.g., `TopicKeyStart`, `TopicKeyBuild`). Constants live in each domain's `core/topickey` package; this package defines only the `TopicKey` type and registry machinery. The actual queue topic name is configured separately, so library consumers can use their own naming conventions.

## Error Handling

The consumer passes every non-nil controller error through the configured `errs.ErrorProcessor` once and then uses `errs.IsRetryable` to decide the transport action:

- **`return nil`** — success, message is acked.
- **`delivery.Hold(delayMs)` then `return nil`** — success that chose to wait: the message is postponed instead of acked. It redelivers after the delay as a barrier its partition waits behind, and the redelivery does not count toward the retry limit (`Attempt()` restarts at 1). A hold is only honored on success — if `Process` returns an error, the failure outcome below wins and the recorded hold is discarded (logged, `hold_ignored` counter). Use hold for backoff loops (waiting for a budget slot, polling an external status) instead of acking and republishing to your own topic.
- **non-nil, retryable after processing** — message is nacked for redelivery (visibility timeout drives the retry delay).
- **non-nil, non-retryable after processing** — message is rejected, which moves it to the DLQ if one is configured for the subscription, or simply acks-and-drops if not.

Controllers therefore have two equally valid ways to surface a transient failure:

1. Return an unclassified error and let a classifier wired into the processor recognise it (e.g. a `*gomysql.MySQLError` with a deadlock code → `mysqlerrs.Classifier` → retryable).
2. Return `errs.NewRetryableError(...)` (or `NewUserError`, `NewDependencyError`, ...) explicitly when the controller already knows the right verdict — these framework wraps short-circuit any classifier walk.

```go
func (c *MyController) Process(ctx context.Context, delivery consumer.Delivery) error {
    msg := delivery.Message()

    result, err := c.service.Process(ctx, msg.Payload)
    if err != nil {
        if isUserCaused(err) {
            return errs.NewUserError(err)   // reject → DLQ, never retried
        }
        return err                          // let the processor classify; nack if retryable
    }

    return nil  // ack → done
}
```

When the consumer is wired with `errs.AlwaysRetryableProcessor` (DLQ reconciliation), the framework overrides this: every non-nil error is forced retryable so the DLQ message comes back for another attempt. See `submitqueue/orchestrator/controller/dlq/README.md`.

The consumer records controller operations with `process.start` and `process.finish`. The finish histogram records both latency and completion count with `result=success|error|cancel`; error and cancellation series also include `origin=infra|infra_retryable|user` and `dependency=yes|no`. These dimensions are added after error processing, so they describe the classified error that drives ack, nack, or reject behavior rather than the controller's raw return value. The lifecycle histogram count replaces separate received, processed, and controller-error counters.

The consumer also owns lifecycle metrics for the resulting `ack`, `nack`, `postpone`, or `reject` transport operation. Queue controllers should emit only domain-specific event counters; they must not duplicate the consumer-owned `process` lifecycle metrics.

## Which wait do I want?

Several mechanisms can delay work; they mean different things. Pick by what you're trying to say:

| You want to say | Use | Partition while waiting |
|---|---|---|
| "This delivery failed — retry it" | return a retryable error (framework nacks) | keeps flowing — a failure never halts its partition |
| "I'm still working — keep my lease" | `delivery.ExtendVisibilityTimeout(...)` | blocked behind the in-flight delivery |
| "Done for now — wake this partition in N ms" | `delivery.Hold(N)` then `return nil` | paused behind the postponed message (barrier), redelivers first in order |
| "Stop this controller/partition from outside" (tests, operators) | consumer gate (`platform/extension/consumergate`) | paused — blocked deliveries are parked + postponed until the gate opens |

Gate vs hold, since both pause a partition through the same postpone mechanism: the **gate** is an external stop — someone stops the controller at the door, before `Process` ever sees the message, and the wait ends when they open it. **Hold** is a controller-chosen wait — the controller saw the work and decided to come back later, and the wait ends on its own timer. Business logic never closes or opens gates; a controller that needs to back off uses hold.

## Progress checkpoints

Controllers that need progress-driven visibility renewal can create a per-delivery reporter with `NewVisibilityProgressReporter`, supplying their chosen extension callback and subscription's visibility timeout. The generic `platform/progress.Reporter` contract does not prescribe an action: this consumer adapter supplies the visibility policy, while dependencies see only progress checkpoints. Other controllers are unchanged.

The first checkpoint establishes a fresh visibility window. Subsequent checkpoints renew once roughly one third of that window has elapsed. `BeforeBlocking` bypasses that throttling when the remaining window cannot cover the caller's bounded operation plus headroom. A longer reservation is never shortened by an ordinary checkpoint. Renewal is synchronous, serialized across callers, and bounded by the lesser of one third of the normal visibility window and the last confirmed window's remaining time; no renewal goroutine is started.

All reporter calls must finish before `Process` returns. Renewal failures are retained, so a later checkpoint cannot hide an earlier failure, and a known-expired window is not revived. Dependencies must propagate checkpoint errors. Callers must independently enforce blocking-call deadlines and any overall runtime limit: no checkpoints execute while an opaque call is blocked. A visibility extension is not proof of partition ownership and cannot fence an older delivery.

## Lifecycle

1. **Register** controllers before starting.
2. **Start** subscribes to all topics and spawns consume loops. Startup is atomic — if any subscription fails, all started subscriptions are cleaned up.
3. **Stop** cancels all subscriptions and waits for goroutines to finish (with timeout budget split across controllers).

Once stopped, the consumer cannot be restarted — `Register()` and `Start()` return errors.
