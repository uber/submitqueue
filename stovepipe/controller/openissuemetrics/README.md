# Open-issue metrics

Collects queue-wide snapshots through the shared
[periodic controller](../periodicmetrics/README.md). Metrics use the
`stovepipe.openissuemetrics` prefix and a `queue` tag.

| Gauge | Value |
| --- | --- |
| `open_issues` | Number of open issues |
| `oldest_open_issue_timestamp_seconds` | Oldest current opening or reopening, in Unix seconds; zero when none are open |
| `open_issues_by_age` | Count per mutually exclusive `age_bucket` |
| `issue_snapshot_timestamp_seconds` | Last successful scan completion, in Unix seconds |
| `oldest_pending_tracking_timestamp_seconds` | Oldest completed terminal build analysis awaiting issue tracking, in Unix seconds; zero when none is pending |

A fresh snapshot means collection succeeded, not that tracking is caught up. For a positive pending-tracking timestamp, calculate waiting time as query time minus that timestamp. Running validations and unfinished analysis do not contribute. Finalized or abandoned tracking clears pending work. Match backlog and snapshot freshness to the same reporter.

For a positive oldest-issue timestamp, calculate age as
`max(0, query_time_seconds - timestamp)`. Repeated reports do not reset the
opening timestamp.
The collector checks open-index entries against lifecycle summaries. Reads are
not transactional; concurrent changes may appear in the next snapshot.
Failed or canceled scans publish no backlog gauges or success timestamp.

Age boundaries: **1m, 5m, 10m, 15m, 30m, 45m, 1h, 2h, 4h, 8h, 12h,
1d, 2d, 7d, 14d, 30d**. Bounds are lower-inclusive and upper-exclusive,
with an overflow band. Labels use Go durations, such as `0s_to_1m0s` and
`720h0m0s_plus`. Every successful scan emits all bands, including zeros.

Collection health uses standard `issue_snapshot.start` and
`issue_snapshot.finish` operation metrics. Storage setup failures increment
`issue_snapshot_storage_errors`; future opening timestamps increment
`issue_timestamp_future` and fall in the youngest age band; their raw timestamps
are preserved.
