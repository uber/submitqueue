# SQL Queue Implementation

MySQL-based distributed queue with partition leasing, delivery state tracking, and at-least-once delivery.

For design rationale, guarantees, and trade-offs, see the [RFC](../../../../doc/rfc/sql-queue-rfc.md).

## Quick Start

```go
import (
    "database/sql"
    _ "github.com/go-sql-driver/mysql"
    queueMySQL "github.com/uber/submitqueue/platform/extension/messagequeue/mysql"
    extqueue "github.com/uber/submitqueue/platform/extension/messagequeue"
    entityqueue "github.com/uber/submitqueue/platform/base/messagequeue"
)

// Setup
db, _ := sql.Open("mysql", "user:pass@tcp(localhost:3306)/db")
q, _ := queueMySQL.NewQueue(queueMySQL.Params{
    DB:           db,
    Logger:       logger,
    MetricsScope: metrics,
})
defer q.Close()

// Publish
msg := entityqueue.NewMessage("msg-id", []byte(`{"data": "value"}`), "repo-123", nil)
q.Publisher().Publish(ctx, "land_events", msg)

// Subscribe with per-subscription config
subConfig := extqueue.DefaultSubscriptionConfig("worker-1", "orchestrator")
deliveryCh, _ := q.Subscriber().Subscribe(ctx, "land_events", subConfig)
for delivery := range deliveryCh {
    if err := process(delivery.Message()); err != nil {
        delivery.Nack(ctx)  // Retry
        continue
    }
    delivery.Ack(ctx)
}
```

## Configuration

Per-subscription configuration enables different settings for each topic:

```go
import extqueue "github.com/uber/submitqueue/platform/extension/messagequeue"

subConfig := extqueue.DefaultSubscriptionConfig("worker-1", "consumer-group")

subConfig.PollIntervalMs = 50                         // Poll frequency (milliseconds)
subConfig.MaxPollIntervalMs = 1000                    // Idle backoff ceiling (milliseconds)
subConfig.BatchSize = 20                              // Messages per poll
subConfig.VisibilityTimeoutMs = 60000                 // Retry delay (milliseconds)
subConfig.LeaseRenewalIntervalMs = 10000              // Lease renewal frequency (milliseconds)
subConfig.LeaseDurationMs = 30000                     // Lease timeout (milliseconds)
subConfig.Retry.MaxAttempts = 3                       // Max retries before DLQ
subConfig.Retry.InitialBackoffMs = 1000               // Initial retry backoff (milliseconds)
subConfig.Retry.MaxBackoffMs = 30000                  // Max retry backoff (milliseconds)
subConfig.Retry.BackoffMultiplier = 2.0               // Backoff multiplier for exponential backoff
subConfig.DLQ.Enabled = true                          // Enable dead letter queue
subConfig.DLQ.TopicSuffix = "_dlq"                    // DLQ topic suffix
```

**Key Configuration Fields:**

| Field | Description |
|-------|-------------|
| `SubscriberName` | Unique worker identifier for partition leasing (e.g., hostname, pod name) |
| `ConsumerGroup` | Consumer group for independent offset tracking |
| `PollIntervalMs` | How often to poll for new messages while polls keep delivering |
| `MaxPollIntervalMs` | Ceiling for backing off polls that find nothing to deliver; the most extra delay a message to a quiet partition, or a retry, postpone or visibility expiry, can see. At or below `PollIntervalMs` disables backoff |
| `PartitionDiscoveryIntervalMs` | How often to discover partitions, attempt lease acquisition, and reconcile workers |
| `BatchSize` | Maximum messages to fetch per poll. Set to `1` for strict serialization |
| `VisibilityTimeoutMs` | How long messages are invisible after fetch. Must exceed max processing time for `BatchSize=1` |
| `LeaseRenewalIntervalMs` | How often to renew partition leases |
| `LeaseDurationMs` | How long leases remain valid without renewal |
| `Retry.MaxAttempts` | Maximum processing attempts before DLQ; zero retries indefinitely |
| `DLQ.TopicSuffix` | Suffix appended to topic name for DLQ (e.g., `"orders"` → `"orders_dlq"`) |

## Package Layout

```
platform/extension/messagequeue/mysql/
├── sql.go                          # NewQueue constructor, wires stores → publisher/subscriber
├── stores.go                       # Internal store interfaces (messageStore, offsetStore, etc.)
├── message_store.go                # queue_messages table operations (immutable log)
├── delivery_state_store.go         # queue_delivery_state table operations (per-consumer-group)
├── offset_store.go                 # queue_offsets table operations (watermark tracking)
├── partition_lease_store.go        # queue_partition_leases table operations
├── subscriber_heartbeat_store.go   # queue_subscriber_heartbeats table operations
├── publisher.go                    # Publisher implementation
├── subscriber.go                   # Subscriber, delivery, goroutine management
├── constants.go                    # Log key constants
├── errors.go                       # Error types
├── schema/                         # SQL schema files (one per table)
│   ├── queue_messages.sql
│   ├── queue_delivery_state.sql
│   ├── queue_offsets.sql
│   ├── queue_partition_leases.sql
│   └── queue_subscriber_heartbeats.sql
└── ctl/                            # Admin CLI (see ctl/README.md)
```

## Internal Architecture

### Database Tables

| Table | Purpose | Scoped To |
|-------|---------|-----------|
| `queue_messages` | Immutable append-only message log | `(topic, partition_key)` — shared across consumer groups |
| `queue_delivery_state` | Visibility, ack state, retry count, postponed flag | `(consumer_group, topic, partition_key, offset)` |
| `queue_offsets` | Contiguous acked watermark | `(consumer_group, topic, partition_key)` |
| `queue_partition_leases` | Partition lease coordination | `(consumer_group, topic, partition_key)` |
| `queue_subscriber_heartbeats` | Active subscriber tracking | `(consumer_group, topic, subscriber_name)` |

`queue_delivery_state` has a `postponed BOOLEAN NOT NULL DEFAULT FALSE` column that supports `Delivery.Postpone`. `MarkPostponed` sets `invisible_until = now + delay`, resets `retry_count` to 0, and sets the flag. While the flag is set and the row is invisible, the poll loop treats the message as a **barrier** — it stops scanning the partition instead of skipping past it (nacked rows keep skip-and-continue semantics, so a failed message never halts its partition). On the next `MarkDelivered` the flag is consumed: the `retry_count` increment is skipped and the flag cleared, so a postponed redelivery restarts as attempt 1 and only consecutive real failures count toward `Retry.MaxAttempts`. Default FALSE keeps existing rows back-compatible.

See `schema/` for full SQL definitions. See the [RFC](../../../../doc/rfc/sql-queue-rfc.md#database-schema) for field-level documentation.

### Store Architecture

Each table is backed by an internal store interface defined in `stores.go`. Stores:
- Query only their own table (no cross-table JOINs)
- Return errors via `fmt.Errorf` (no logging, no error classification)
- Use `metrics.Begin`/`Complete` for latency and success/failure tracking

The subscriber layer orchestrates cross-store operations (e.g., watermark advancement queries both `messageStore` and `deliveryStateStore`) and owns all logging and error classification.

### Goroutine Model

Each subscription has a **supervisor goroutine** (`managePartitions`) that discovers partitions, acquires leases, sends heartbeats, rebalances, and reconciles per-partition worker goroutines.

```
Subscribe()
  └── managePartitions (supervisor)       ← tracked by sub.done
        ├── partitionWorker("part-1")     ← tracked by sub.workerWg
        ├── partitionWorker("part-2")
        └── partitionWorker("part-3")
```

Each partition worker runs independently — polls the DB, checks deliverability via `GetDeliveryState` per message, and sends deliveries to the shared channel. A slow or blocked partition does not affect other partitions.

Polling adapts to the partition. A poll that delivers keeps the interval at `PollIntervalMs`; each consecutive poll that delivers nothing doubles it, up to `MaxPollIntervalMs`. With the defaults an idle partition waits 200, 400, 800 and then 1000 ms between polls, so a drained partition waiting out its idle-lease grace costs a fraction of a busy one. Delivering nothing is not the same as being empty: a poll that finds only in-flight rows backs off too, and so does a poll that fails.

When the worker's last outstanding delivery settles (ack, nack, postpone or dead-letter), it polls at once instead of waiting for the timer, so a busy partition fetches its next batch as soon as the previous one is done.

Acks only mark delivery state. Each poll first advances the `queue_offsets` watermark over the contiguous acked prefix and then fetches from it, so rows acked since the last poll never occupy the new batch. A poll whose fetch found nothing above the watermark skips the advance on the next poll: every row is fetched before it can be acked, so there is nothing to advance over until a fetch returns rows again.

### Shutdown Sequence

Cancelling a subscription stops its workers, releases leases, deregisters the heartbeat, and closes `done` and then `deliveryCh` once no worker can send. The ordered steps and their rationale are in the `managePartitions` doc comment in `subscriber.go`.

### Worker Stop Behavior

When a partition worker is stopped (lease lost or shutdown):
- Immediately removed from workers map and context cancelled
- The caller does not wait for the worker to exit: stopping only cancels the context and removes the map entry, and the worker exits on its own shortly after
- `workerWg` tracks the goroutine until it exits. On shutdown, `managePartitions` waits on it before closing the delivery channel, so no worker can send on a closed channel. `Close()` waits up to 30s per subscription for this; on timeout it returns an error and the remaining workers exit asynchronously
- Reconciliation can start a replacement immediately — brief overlap is harmless with at-least-once semantics

### Logger Hierarchy

`sql.go` creates a root `queue_mysql` logger and passes named children to each component:

```
queue_mysql
  ├── .publisher
  ├── .subscriber
  ├── .message_store
  ├── .delivery_state_store
  ├── .offset_store
  ├── .partition_lease_store
  └── .subscriber_heartbeat_store
```

Stores do not log errors — they return them. The subscriber propagates all errors to the top call site (`managePartitions` or `run`), which logs once with full context (`topic`, `consumer_group`, `subscriber_name`).

## Testing

### Unit Tests

```bash
bazel test //platform/extension/messagequeue/mysql:mysql_test --test_output=streamed
bazel test //platform/extension/messagequeue/mysql/ctl/...:all --test_output=streamed
```

### Integration Tests

Requires Docker running:

```bash
bazel test //test/integration/extension/messagequeue/... --test_output=streamed
```

Integration tests cover: publish/subscribe, partition isolation, ordering, visibility timeout, idempotent publish, concurrent publishers, crash recovery, multiple consumer groups, rebalancing, DLQ, graceful shutdown, non-blocking in-flight messages, the postpone barrier, strict serialization (`BatchSize=1`), and independent consumer group state.
