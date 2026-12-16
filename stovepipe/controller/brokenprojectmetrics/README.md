# Broken-project metrics

Collects queue-wide snapshots through the shared
[periodic controller](../periodicmetrics/README.md). Metrics use the
`stovepipe.brokenprojectmetrics` prefix and a `queue` tag.

| Gauge | Value |
| --- | --- |
| `project_analysis_enabled` | Project-analysis setting at the last successful observation: 1 when enabled, otherwise 0 |
| `project_snapshot_timestamp_seconds` | Last successful observation completion, in Unix seconds, including disabled observations |
| `broken_projects` | Number of currently broken projects |
| `oldest_broken_project_timestamp_seconds` | Oldest current breakage start, in Unix seconds; zero when none are broken |
| `broken_projects_by_age` | Count per mutually exclusive `age_bucket` |
| `oldest_pending_tracking_timestamp_seconds` | Oldest completed project analysis awaiting project tracking, in Unix seconds; zero when none is pending |

A fresh snapshot means collection succeeded, not that tracking is caught up. For a positive pending-tracking timestamp, calculate waiting time as query time minus that timestamp. Running validations and unfinished analysis do not contribute. Finalized or abandoned tracking clears pending work. This gauge is collected only while project analysis is enabled.

Each observation reads the queue's project-analysis setting. When disabled, it reports enablement and successful-observation time without reading project storage or updating project-health gauges. When enabled, it reports enablement and observation time only after successfully collecting project health. Configuration failures and failed or canceled scans leave the previous observation unchanged.

Use project-health gauges only when project analysis is enabled and the observation timestamp is fresh, matched to the same reporter. A stale or missing timestamp indicates that successful observations have stopped.

For a positive oldest-breakage timestamp, calculate age as `max(0, query_time_seconds - timestamp)`. Later broken results do not reset the breakage start.

Age boundaries: **1m, 5m, 10m, 15m, 30m, 45m, 1h, 2h, 4h, 8h, 12h,
1d, 2d, 7d, 14d, 30d**. Bands are lower-inclusive and upper-exclusive, plus
an overflow band. Labels use Go durations, such as `0s_to_1m0s`. Every successful
scan emits all bands, including zeros. Future breakage timestamps fall in the
youngest age band; their raw timestamps are preserved.
