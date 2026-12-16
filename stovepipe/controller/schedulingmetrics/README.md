# Scheduling metrics

Collects queue-wide observations through the shared [periodic controller](../periodicmetrics/README.md). Metrics use the `stovepipe.schedulingmetrics` prefix and a `queue` tag.

Collection defaults to every minute, with a 45-second timeout. Configure `stages.schedulingMetrics.period` and `timeout` independently of the other collectors. Freshness queries must allow for the selected collection interval.

| Gauge | Value |
| --- | --- |
| `pending_requests` | Accepted requests eligible for admission; excludes obsolete ordinary requests but includes explicit full requests |
| `process_paused` | 1 when the process stage's execution gate is closed; otherwise 0 |
| `processing_requests` | Requests observed in Processing, including those awaiting build dispatch or finalization |
| `head_pending_ingestion` | 1 when the source-control head differs from the latest request, or no request exists; otherwise 0 |
| `oldest_pending_dispatch_timestamp_seconds` | Oldest admission timestamp awaiting a retained trigger event, excluding paused dispatches |
| `oldest_active_build_timestamp_seconds` | Oldest retained trigger timestamp among queued or running builds |
| `oldest_pending_finalization_timestamp_seconds` | Oldest retained build-completion timestamp among requests still Processing |
| `queued_builds` | Associated CI builds accepted but not yet running |
| `running_builds` | Associated CI builds currently running |
| `unrecorded_build_completions` | Terminal builds whose completion event is not retained yet |
| `in_flight_requests` | Cached occupied admission slots |
| `concurrency_limit` | Configured simultaneous-validation limit |
| `snapshot_valid` | 1 after successful collection; 0 after failed or incomplete collection |
| `snapshot_timestamp_seconds` | Last successful collection completion, in Unix seconds |

The oldest-event timestamps use Unix seconds; zero means no matching timestamp is available. For positive timestamps, calculate age as `max(0, query_time_seconds - timestamp)`.

Failed collections set `snapshot_valid` to zero but retain previous data and the last-success timestamp. Queries must check validity and freshness from the same reporter. Do not sum whole-queue observations across replicas.

Terminal requests remain in the active-request index until required issue and project tracking finishes or is abandoned. They do not count as pending or processing validations. This keeps completed analysis discoverable by the issue and project collectors without scanning request history.
