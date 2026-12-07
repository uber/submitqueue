# Broken-project metrics

Collects queue-wide snapshots through the shared
[periodic controller](../periodicmetrics/README.md). Metrics use the
`stovepipe.brokenprojectmetrics` prefix and a `queue` tag.

| Gauge | Value |
| --- | --- |
| `broken_projects` | Number of currently broken projects |
| `oldest_broken_project_timestamp_seconds` | Oldest current breakage start, in Unix seconds; zero when none are broken |
| `broken_projects_by_age` | Count per mutually exclusive `age_bucket` |
| `project_snapshot_timestamp_seconds` | Last successful scan completion, in Unix seconds |

For a positive oldest-breakage timestamp, calculate age as
`max(0, query_time_seconds - timestamp)`. Later broken results do not reset the
breakage start. Failed or canceled scans leave previous gauges and the success
timestamp unchanged.

Age boundaries: **1m, 5m, 10m, 15m, 30m, 45m, 1h, 2h, 4h, 8h, 12h,
1d, 2d, 7d, 14d, 30d**. Bands are lower-inclusive and upper-exclusive, plus
an overflow band. Labels use Go durations, such as `0s_to_1m0s`. Every successful
scan emits all bands, including zeros. Future breakage timestamps fall in the
youngest age band; their raw timestamps are preserved.
