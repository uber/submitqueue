# Stovepipe List API

The [protobuf contract](../../../api/stovepipe/proto/stovepipe.proto) defines the API. Summary fields, acceptance-mapping storage, the List controller, RPC/server wiring, and end-to-end coverage are implemented.

## Overview

`List(ListRequest) -> ListResponse` returns current request summaries for one queue, newest acceptance time first. This is a request listing, not scheduler position or historical state.

## Contract

| Request field | Type | Meaning |
| --- | --- | --- |
| `queue` | string | Required configured queue. |
| `accepted_at_or_after_ms` | optional int64 | Inclusive lower acceptance-time bound. |
| `accepted_before_ms` | optional int64 | Exclusive upper acceptance-time bound. |
| `page_size` | int32 | Default 50; maximum 200. Zero means default. |
| `page_token` | string | Empty for the first page; otherwise an opaque continuation. |

The response contains only `requests` and `next_page_token`. No matches returns an empty page; an empty continuation means no further row was observed.

Continuations repeat the same queue. Time bounds may be omitted or must match the token; page size may change. Tokens preserve the query bounds and continue exclusively after the last returned ordering key. Invalid inputs and mismatched tokens fail the request. Every page follows the service's queue-access policy.

## Ordering and Time Defaults

Order is descending `(accepted_at_ms, request_id)`, using the numeric request ID only to break timestamp ties. Only requests with `accepted_at_ms > 0` are included; `0` means unknown. See [request identity](request-identity.md#pagination-and-wire-contracts) for older token compatibility.

All timestamps are Unix milliseconds. Time selection is `lower <= accepted_at_ms < upper`. Omitted lower defaults to `0`; omitted upper defaults to server `now`, sampled once on the first page and retained in the token. Require `0 <= lower < upper`; explicit future bounds are allowed. There is no mandatory window, implicit 24-hour cutoff, or maximum window width.

Returned state is current, not state as of the upper bound. Pagination is not a snapshot: concurrent materialization may affect membership and state.

## Request Summary

This is the wire representation of the existing domain `RequestSummary`, not another stored projection. The status RPC remains unchanged; it can later add this message as a nested field while retaining its existing flat fields for compatibility. Nested messages have independent field numbers. Summary `state_updated_at_ms` is lifecycle-only, unlike status `updated_at_ms`, which also includes validation results.

| Field | Type | Meaning |
| --- | --- | --- |
| `request_id` | int64 | Positive queue-scoped request ID (decimal string in Protobuf JSON). |
| `queue` | string | Owning queue. |
| `change_uri` | string | Exact ingested URI. |
| `base_uri` | string | Selected baseline; empty before selection or for a full build. |
| `request_state` | string | Current lifecycle state: `accepted`, `processing`, `superseded`, `succeeded`, `failed`, or `cancelled`. |
| `state_updated_at_ms` | int64 | Timestamp of the represented state entry. |
| `accepted_at_ms` | int64 | Timestamp of the original retained accepted entry; `0` means unknown, otherwise positive and immutable. |
| `outcome_reason` | string | Reason for the represented state; empty when unavailable or inapplicable. |
| `project_count` | int32 | Total recorded project results; zero means none recorded. |
| `broken_project_count` | int32 | Recorded project results with degree above zero. |
| `project_analysis_decision` | enum | Saved `ENABLED` or `DISABLED` decision for this request, independent of current queue configuration; defaults to `UNKNOWN` if no decision has been projected. |

The domain already defines a typed [RequestState](../../../stovepipe/entity/request.go). The wire field remains a string to match existing status/history APIs. States and reasons use the existing [public vocabulary](request-log.md#outcome-reasons); clients tolerate future values. Duplicate Ingest calls resolving to the same request produce one row.

## Data and Storage

All listed fields are materialized in [RequestSummary](../../../stovepipe/entity/request_summary.go), including acceptance time and outcome reason from retained logs. Acceptance time is acceptance-log time, not first RPC receipt time. The `project_facts_recorded` event supplies total and broken counts after all project facts and their indexes are durable. Counts follow persisted facts, including adopted immutable facts, rather than retry-time resolver answers. No per-queue counter is needed.

Counts default to zero before project results are recorded, for empty results, and for older summaries without counts. Clients can show the ratio when `project_count` is positive. Lifecycle updates preserve counts, and completion projection preserves lifecycle timestamps and outcome reasons.

Existing databases must add the defaulted `project_count` and `broken_project_count` summary columns before deploying readers or writers that use them. Defaults leave older counts at zero; historical count backfill is not automatic.

Listing uses an immutable mapping keyed by `(queue, accepted_at_ms, request_id)` for known positive acceptance times, then point-reads the corresponding summaries. This adds one small record per request and bounded extra reads, not another mutable status projection. Existing summary keys and public request IDs remain unchanged; no numeric-key migration is needed.

The mapping follows the repository's [storage contract](../../../submitqueue/extension/storage/README.md#key-value-contract): a needed alternate lookup is an explicit primary-key mapping, not a SQL secondary-index requirement. Maintain it idempotently after summary persistence and before dependent publication, using existing retries rather than cross-entity transactions.

## Coverage and Scope

Older requests with `accepted_at_ms = 0` or without a time mapping do not appear in List until repaired or backfilled. Compatible writers materialize both for newly accepted requests. Automatic historical backfill is not part of this proposal; incomplete older-history coverage is an accepted limitation.

V1 has no fixed retention duration or automatic pruning. State/verdict filters, recently-updated order, totals, scheduler position, and snapshot exports are deferred. Validation details and histories remain separate APIs.
