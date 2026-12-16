# Project listing APIs

`ListProjects` and `ListBrokenProjects` expose the latest tracked project summaries within one configured queue. They are not a repository inventory or a listing of per-request validation facts.

- `ListProjects` includes all tracked summaries, including initially green projects.
- `ListBrokenProjects` includes only non-green summaries whose breakage opening matches the broken-project lookup entry. Entries pointing to recovered projects or an earlier breakage are skipped.

## Pagination

Both APIs return projects in ascending bytewise project-ID order. Page size defaults to 50 and accepts 1 through 200. Each storage batch reads one extra entry to detect whether the range continues without consuming that entry.

`ListProjects` continues after the last returned project. `ListBrokenProjects` continues after the last examined lookup entry, including skipped entries. It scans until the page fills, the range ends, or 500 candidates have been inspected. The inspection budget can produce a partial or empty page with a continuation; clients must use the continuation rather than response length to decide whether to continue.

Tokens are opaque, endpoint-specific, and bound to the queue. Page size may change between calls. Results are live, not snapshots: summaries and lookup membership can change between pages. An empty continuation means no further row was observed, not that tracking is complete or the queue is healthy.

## Errors and consistency

Missing or unconfigured queues, invalid page sizes, and malformed or mismatched tokens return `InvalidArgument`. Storage failures and invalid summaries fail the call without a partial response. A missing summary for a broken-project entry, or one with a different project identity, is an error rather than a skipped entry.

Both APIs are read-only. Listing does not repair stale lookup entries or advance project tracking.
