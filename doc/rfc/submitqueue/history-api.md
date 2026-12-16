# Gateway Request History APIs

Design notes for gateway history APIs that return retained lifecycle events selected by SubmitQueue request ID or change URI.

This document captures **design decisions and rationale only**.

## Problem

Users need to inspect how a request progressed through SubmitQueue, not only its current reconciled state. They may start with the `sqid` returned by `Land` or with a provider-specific change URI supplied to `Land`. The request-summary API collapses the append-only request log into one current status, which is appropriate for polling but hides the sequence of events needed for debugging and lifecycle displays.

The gateway owns the request log and is the only service that reads it. The history APIs preserve that ownership boundary by serving gateway-owned `RequestLog` records for the request or requests selected by the caller.

## API Shape

The gateway exposes two read-only RPCs because an `sqid` selects one event list while a change URI may select multiple requests:

```proto
message GetRequestHistoryByIDRequest {
    // Opaque identifier for a request, as returned by Land.
    string sqid = 1;
    // Queue processing the request. Required: a sqid is only resolvable within its own queue.
    string queue = 2;
}

message HistoryEvent {
    // Time the request-log entry was created, in milliseconds since Unix epoch.
    int64 timestamp_ms = 1;
    // Customer-friendly request status recorded by the event.
    string status = 2;
    // Error message associated with the event. Empty if none.
    string last_error = 3;
    // Free-form display or debugging context associated with the event.
    map<string, string> metadata = 4;
}

message GetRequestHistoryByIDResponse {
    // Retained request-log events ordered by timestamp_ms ascending with a stable tie-breaker.
    repeated HistoryEvent events = 1;
}

message GetRequestHistoryByChangeURIRequest {
    // Exact change URI supplied to Land.
    string change_uri = 1;
    // Queue to search. Required: results are scoped to one queue.
    string queue = 2;
}

message RequestHistory {
    // Opaque queue-scoped identifier for the request associated with these events.
    string sqid = 1;
    // Retained request-log events ordered by timestamp_ms ascending with a stable tie-breaker.
    repeated HistoryEvent events = 2;
}

message GetRequestHistoryByChangeURIResponse {
    // Request histories ordered by persisted request receipt time ascending.
    repeated RequestHistory histories = 1;
}

service SubmitQueueGateway {
    rpc GetRequestHistoryByID(GetRequestHistoryByIDRequest) returns (GetRequestHistoryByIDResponse) {}
    rpc GetRequestHistoryByChangeURI(GetRequestHistoryByChangeURIRequest) returns (GetRequestHistoryByChangeURIResponse) {}
}
```

`GetRequestHistoryByID` returns one list of events for exactly one request. `GetRequestHistoryByChangeURI` returns a list of request histories because the same change can be submitted more than once. Each history includes its `sqid` so callers can distinguish submissions and use the identifier with other gateway APIs.

## Status Contract

`HistoryEvent.status` is a string, not a protobuf enum. Its value is populated from `entity.RequestStatus`, the same customer-facing status type stored in `RequestLog` and returned by `GetRequestSummaryByID` and `GetRequestSummaryByChangeURI`.

Keeping the wire field as a string allows SubmitQueue to add request statuses without requiring clients to adopt a new generated enum before they can read the response. Clients must tolerate status strings they do not recognize.

History entries with `type=event` carry an `event` string instead of a request status. For build attempts, `building` records an observed attempt; `built`, `build_failed`, and `build_cancelled` record an observed successful, failed, or cancelled outcome. Their metadata identifies the batch, path, attempt and build, with `build_url` when supplied by the build runner. These events never update the current request status: a failed path can coexist with another successful path, and cancelling an obsolete build does not cancel its request. A missing outcome is unknown, including older retained history and attempts whose terminal result was never observed; cancellation intent alone is not a cancelled outcome. Clients must retain or tolerate unfamiliar event strings.

## Event Projection

The history APIs do not introduce a projection table or persist a second history model. Their controllers read retained rows directly from `RequestLogStore` and map each stored `RequestLog` row to exactly one `HistoryEvent` in the protobuf response:

| `RequestLog` field | `HistoryEvent` field |
| --- | --- |
| `TimestampMs` | `timestamp_ms` |
| `Status` | `status` |
| `LastError` | `last_error` |
| `Metadata` | `metadata` |

`RequestVersion` is intentionally excluded. It is an internal reconciliation signal used to determine the current state and is not part of the public lifecycle event contract.

`RequestID` is excluded from each event because the request is identified by the `GetRequestHistoryByID` request or by `RequestHistory.sqid`.

## Ordering

Events are returned in `timestamp_ms` ascending order so the response reads as a lifecycle from oldest to newest. This matches the ordering contract of `RequestLogStore.List`.

Request-log timestamps are generated by callers, not by the storage backend. The API therefore defines chronological order by the recorded `timestamp_ms`, not database insertion order.

Multiple events may have the same timestamp. Events with equal timestamps are ordered by a stable, implementation-defined tie-breaker so repeated reads of the same retained rows return the same sequence. The tie-breaker is not exposed in the API because it has no lifecycle meaning. For example, the MySQL implementation uses the persisted `salt` column as its secondary sort key.

`GetRequestHistoryByChangeURIResponse.histories` groups by request and orders the groups by ascending persisted `received_at_ms` from the change-to-request mapping, not by event time or request ID. Equal receipt times have a deterministic bytewise tie-break on opaque IDs; IDs are not sorted numerically. Within each group, events keep the timestamp order above.

## Preserve Every Stored Event

Both history RPCs return one event for every retained request-log row. They do not deduplicate, coalesce adjacent statuses, reconcile events into a current state, or otherwise rewrite the sequence.

Repeated or equivalent entries can be produced by retries. For example, a producer or consumer may retry after an uncertain failure, and DLQ reconciliation may append a replacement entry when it cannot confirm that an earlier insert succeeded. `RequestLogStore.Insert` is append-only and does not provide an idempotency key.

These repeated entries are part of the stored audit trail and must remain visible. Hiding them would require an arbitrary definition of event equivalence and could conceal useful retry behavior during debugging.

## Pagination

The initial RPCs return all currently retained events matching the selected identifier in one response and do not support pagination.

A SubmitQueue request has a bounded lifecycle under normal operation, and a change is expected to have a modest number of retained submissions, so the additional cursor and query complexity is not justified initially. Pagination can be added later if production histories demonstrate that response size needs an explicit bound.

## Consistency

The history APIs are eventually consistent. Direct request-log writes become visible after storage persistence, while events sent through the log topic become visible after the gateway consumes and persists them. A successful response may therefore briefly omit recently emitted events.

Unlike request-summary retrieval, the history APIs do not reconcile competing log entries. They expose retained event sequences directly.

## Errors

Error behavior follows the conventions established by request-summary retrieval:

- An invalid [request ID](workflow.md#resource-ids) passed to `GetRequestHistoryByID` is an invalid request.
- An empty `change_uri` passed to `GetRequestHistoryByChangeURI` is an invalid request.
- An invalid [queue name](workflow.md#resource-ids) passed to either RPC is an invalid request. Both selectors are queue-scoped so that the retained history is shardable by queue; a sqid or change URI from another queue is reported as not found.
- If no request-log records exist for an `sqid`, `GetRequestHistoryByID` returns the existing `RequestNotFoundError`.
- If no retained request histories match a `change_uri`, `GetRequestHistoryByChangeURI` returns a change-URI-specific not-found user error.
- A request-log storage failure is returned as an infrastructure error.

Using the existing request not-found error for `sqid` lookups keeps point lookups consistent across the gateway API.

## Flow

```text
GetRequestHistoryByIDRequest(queue, sqid)
        |
        v
validate queue and sqid
        |
        v
resolve the queue's stores
        |
        v
RequestLogStore.List(sqid)
        |
        v
project each RequestLog to one HistoryEvent
        |
        v
GetRequestHistoryByIDResponse(events)

GetRequestHistoryByChangeURIRequest(queue, change_uri)
        |
        v
validate queue and change_uri
        |
        v
resolve the queue's stores
        |
        v
resolve matching sqids within the queue
        |
        v
RequestLogStore.List(sqid) for each match
        |
        v
project each RequestLog to one HistoryEvent
        |
        v
GetRequestHistoryByChangeURIResponse(histories)
```

The API contract does not prescribe how a change URI is mapped to matching requests. That lookup is an implementation concern and must preserve the gateway's ownership of the history read path.
