# Queue health metrics

Collects last-green and ref-head change timestamps through the shared
[periodic controller](../periodicmetrics/README.md). Metrics use the
`stovepipe.queuehealthmetrics` prefix and a `queue` tag.

| Gauge | Value |
| --- | --- |
| `last_green_timestamp_seconds` | Last-green change creation time, in Unix seconds |
| `ref_head_timestamp_seconds` | Ref-head change creation time, in Unix seconds |

Calculate last-green age from query time minus its timestamp, and distance behind
head from the head timestamp minus the last-green timestamp. Clamp negative
results to zero. A queue without a last-green change emits no timestamp gauges.
