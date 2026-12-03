# Queue health metrics

`NewTask` supplies the queue-health collection implementation to the shared
[periodic controller](../periodicmetrics/README.md). This package owns storage
and source-control lookups and metric calculations; it does not decode queue
messages, own subscriptions, or schedule deliveries.

The reference host registers this task on `queuehealthmetrics`, in consumer group
`stovepipe-queuehealthmetrics`, and seeds one recurring delivery per queue.

Metrics use the `stovepipe.queuehealthmetrics` prefix and a `queue` tag:

| Gauge | Value |
| --- | --- |
| `last_green_timestamp_seconds` | Last-green change creation time, in Unix seconds |
| `last_green_duration_seconds` | Age of the last-green change, in seconds |
| `ref_head_timestamp_seconds` | Ref-head change creation time, in Unix seconds |
| `last_green_behind_head_seconds` | Ref-head creation time minus last-green creation time, in seconds |

A queue with no last-green change emits `last_green_missing` and `observed` without gauges.
