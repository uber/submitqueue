# Gateway Request Summary and List APIs

## RFC Status

Implemented. The gateway RPCs `GetRequestSummaryByID`, `GetRequestSummaryByChangeURI`, and `List` follow this contract (`submitqueue/gateway/controller/request_summary.go`, `submitqueue/gateway/controller/list.go`).

This document is the gateway-owned request context and materialized status model used by request-summary retrieval and `List`.

## Problem

The gateway currently stores an append-only request log and reconciles it at read time for request-summary retrieval. Request-log entries contain status, error, and display metadata, but they do not contain the immutable request context needed by user-facing APIs: queue name, submitted change URIs, and the time the gateway received the request.

The required read patterns are:

1. Look up the current status and request context by sqid.
2. Look up the current status and request context by change URI.
3. List requests received for one queue during a bounded time range.

The append-only request log is not shaped for the second or third query. Serving `List` by scanning and reconciling logs at runtime would also make query cost proportional to historical log volume. The gateway therefore needs a write-time materialized read model in addition to the request log.

## Decisions

1. The gateway exposes `GetRequestSummaryByID` for sqid lookup and `GetRequestSummaryByChangeURI` for exact change URI lookup.
2. A change URI lookup returns all requests containing that exact URI, ordered by receipt time descending.
3. Every read selector is queue-scoped. `GetRequestSummaryByID` and `GetRequestSummaryByChangeURI` both require a queue alongside the sqid or change URI, so every table is shardable by queue. A change URI landed into several queues matches separately in each, and looking it up across queues is one call per queue.
4. `List` accepts one queue and a required receipt-time range. It does not accept sqid or URI selectors.
5. The `List` time range is based only on gateway receipt time, not lifecycle overlap.
6. The request-summary RPCs and `List` return the same materialized current state and immutable request context. Neither endpoint returns the request-log timeline.
7. Materialization happens on write. Reads do not reconcile the append-only log at request time.
8. The data model uses separate query-shaped stores rather than secondary indexes.
9. Existing rows are not backfilled. Requests received before rollout may be unavailable through the new read model.
10. Retention and pruning are outside the scope of this RFC.
11. Land receipts begin in the internal `accepting` state. `accepting` requests are excluded from request-summary retrieval and `List` until successful pipeline publication promotes them to `accepted`, or a later pipeline event proves that publication succeeded.

## Vocabulary

`sqid` is the public API name for a SubmitQueue request identifier. Storage contracts may call the same value `request_id`.

`received_at_ms` is the immutable gateway timestamp captured after Land passes synchronous request validation and the gateway begins persisting the request. It is not the time at which the orchestrator validates, accepts, or completes the request.

## API Contract

### Request Summary Retrieval

The gateway exposes two explicit RPCs:

```proto
rpc GetRequestSummaryByID(GetRequestSummaryByIDRequest) returns (GetRequestSummaryByIDResponse) {}
rpc GetRequestSummaryByChangeURI(GetRequestSummaryByChangeURIRequest) returns (GetRequestSummaryByChangeURIResponse) {}
```

`GetRequestSummaryByID` requires a non-empty sqid and a non-empty queue. `GetRequestSummaryByChangeURI` requires a non-empty exact change URI and a non-empty queue. A sqid is only resolvable within its own queue, so naming a queue the request does not belong to is reported as not found rather than as a mismatch.

An sqid lookup returns exactly one request summary when found. A change URI lookup returns every matching request summary ordered by `(received_at_ms DESC, sqid DESC)`. The sqid tie-breaker makes the result deterministic when requests share a millisecond.

`GetRequestSummaryByID` returns one request summary. `GetRequestSummaryByChangeURI` returns a list of request summaries. Each summary contains sqid, queue, change URIs, receipt time, current status, last error, and display metadata.

The URI result is intentionally unpaginated and has a hard maximum of 100 requests. A change is expected to have only a small number of SubmitQueue requests, generally fewer than one hundred. Exceeding the maximum returns an error rather than silently truncating the result.

### List

`List` is a queue-scoped request receipt history query. It requires a queue and a bounded half-open receipt-time interval. The first page must supply both bounds, and the start must be less than the end.

Results are ordered by `(received_at_ms DESC, sqid DESC)`, so the newest requests are returned first. Pagination uses an opaque, versioned token bound to the original queue and time range plus the last returned ordering tuple. A continuation needs only the queue and the token: the window comes from the token, and a bound the caller also supplies must match it. Each response echoes the window it was read from, so a client can show it without decoding the token. The token is not signed; the gateway validates every field, and a forged token can only select a window the caller could have asked for directly.

Page size is optional and subject to a server default and maximum.

New requests may appear before the first page while a caller is paging. The immutable tuple cursor prevents duplicates within the caller's traversal.

The first version does not filter by current status. Current status is mutable, while the receipt lookup is ordered by immutable receipt time. Efficient status filtering requires an additional application-maintained membership projection keyed by queue, status, receipt time, and sqid. That projection is deferred until a concrete server-side filtering use case justifies its write and reconciliation cost. Clients may filter a returned page for presentation, but client-side filtering is not equivalent to a server-side filtered query.

## Errors

Invalid selectors, invalid time ranges, invalid page sizes, invalid page tokens, and URI results above the hard maximum are user errors. A lookup with no matching request returns a not-found user error.

The transport representation of these errors follows the gateway-wide RPC error contract and is outside the scope of this RFC. This RFC does not introduce an endpoint-specific wire error model.

## Gateway-Owned Read Model

The gateway owns the append-only request log, materialized request summaries, and lookup stores. The orchestrator's request and change stores are pipeline working state with different retention semantics, so neither API reads them.

### Request Summary by Sqid

The authoritative request summary is keyed by `(queue, sqid)`. It contains immutable request context plus the current materialized request-log winner and the reconciliation state needed to compare a later log entry without rereading historical logs.

The immutable context is queue, change URIs, and receipt time. The mutable response state is status, last error, and metadata. The internal `accepting` admission state is not returned by the API. The projection version fields used for optimistic conditional writes are internal and are not part of the API response.

The key supports authoritative lookup and conditional status updates for one request without a secondary index, and leads with the queue so the table is shardable by queue.

### Requests by Receipt Time

The immutable `request_receipt` lookup contains only `(queue, received_at_ms, request_id)` as its primary key and supports a bounded descending scan over `(received_at_ms, request_id)`. Request IDs break timestamp ties in string order, not numeric order. A backend may use a reverse range scan or descending-encode the ordered key components; cursors always carry the original receipt time and request ID.

List resolves these keys through `request_summary`; the lookup does not duplicate response fields.

The logical key covers the `List` queue predicate, receipt-time range, newest-first ordering, and complete keyset cursor in one bounded scan.

### Requests by Change URI

The URI reverse mapping is logically keyed by `(queue, change_uri, received_at_ms, sqid)` and must support a bounded descending scan over `(received_at_ms, sqid)` within one queue. As with the receipt lookup, a backend may use a reverse range scan or descending-encoded key components while exposing cursors and results in the original values. The mapping contains immutable lookup data and does not duplicate mutable status fields.

The mapping repeats `received_at_ms` because receipt time is part of the promised newest-first ordering. This allows the gateway to perform a bounded ordered scan before resolving the matching authoritative summaries. Without receipt time in the mapping, the gateway would have to fetch and sort every request associated with a URI before enforcing the result maximum.

The logical key supports the bounded `GetRequestSummaryByChangeURI(queue, change_uri)` newest-first scan and deterministic sqid tie-breaker without fetching every matching summary first, and leads with the queue so the table is shardable by queue.

The URI is stored in the canonical form received from the validated Land request. URI normalization rules belong to the change contract or source-control integration and are not introduced by this read model.

## Write Flows

### Land Receipt

After synchronous validation, Land generates the sqid and one receipt timestamp. The gateway persists the authoritative summary in the internal `accepting` state, then publishes the request to the orchestrator. It does not create the URI or receipt mappings while the request remains `accepting`.

After publication succeeds, Land appends the initial `accepted` request log. Materializing `accepted`, `started`, or any later lifecycle state promotes the authoritative summary out of `accepting`, ensures each immutable URI mapping, then ensures the receipt lookup key exists. This handles the race where the orchestrator emits `started` before Land finishes persisting `accepted`.

An `accepted` event is the lowest public lifecycle state. A late `accepted` event is retained in request history but must not replace `started` or any later materialized status.

Pipeline publication is the Land success boundary. If publication fails, Land returns an error and leaves the hidden `accepting` receipt for operational cleanup. If publication succeeds but appending or materializing `accepted` fails, Land still returns the sqid because retrying the RPC would submit a duplicate request that is already in the pipeline. A later pipeline event activates and repairs the public projections.

### Request-Log Materialization

Every gateway request-log persistence path uses the same materialization component. It appends the audit log, compares the incoming entry with the authoritative summary, and conditionally advances the winner. For public summaries, it idempotently ensures URI mappings before the receipt key, including on unchanged or stale-log retries. Lookup-write failures are returned for retry.

The winner comparison preserves the existing current-status reconciliation behavior:

1. A terminal request-state entry with a positive request version beats every non-terminal or unversioned winner.
2. Between versioned terminal entries, the greater request version wins.
3. Equal terminal versions use the greater log timestamp as a tie-breaker.
4. When no versioned terminal winner exists, the greater log timestamp wins.
5. A retained lifecycle status entry promotes an `accepting` summary into the public projections; audit-only events do not.
6. `accepted` cannot replace `started` or any later status, even when the accepted log arrives later.

Materialization uses optimistic concurrency so stale or out-of-order consumers cannot replace a newer winner. Version arithmetic and reconciliation decisions belong to the materialization component; stores perform only mechanical creates, reads, conditional updates, and bounded page queries.

## Read Flows

### Request Summary by ID

The gateway reads the authoritative summary by sqid and returns its current materialized state and immutable context. An `accepting` summary is treated as not found because it has not crossed the public admission boundary. The gateway does not fall back to parsing the sqid, reconciling logs, or reading orchestrator stores.

### Request Summaries by Change URI

The gateway performs a bounded newest-first scan of the URI reverse mapping and then reads the authoritative summary for each resolved sqid. Results preserve the mapping order. URI mappings are created only when the request reaches `accepted` or a later state, so `accepting` receipts are absent by construction. No mapping is a not-found result; exceeding the 100-request maximum is an error. A mapping whose authoritative summary is missing is an internal consistency error that fails the lookup; it is not returned as user-facing not-found and is not silently omitted.

### List by Queue and Receipt Time

The gateway scans `request_receipt` using the queue, receipt-time bounds, and optional keyset cursor, then point-reads `request_summary` for each returned request. Results preserve receipt-key order; the next token uses the last returned receipt. Later status updates cannot move an item across the immutable cursor.

Receipt keys are created only for public summaries. A missing or inconsistent summary fails the page as an internal consistency error rather than silently omitting the request.

## Review Submission History

`ListReviewRequests` reads one queue-scoped Review URI key range, optionally restricted to one byte-exact submitted Change URI, including query decorations. It never scans the queue receipt list. The pure provider grammar derives the shared `change.ReviewURI` value: a GitHub pull request or Phabricator revision groups its submitted versions, while a commit-only Git Change URI is its own Review URI. Different commits on one Git ref are different reviews. Integration wiring supplies the same grammar registry to materialization and reads, independently of metadata transports.

Pages contain at most 200 public summaries, newest receipt first with bytewise request ID tie-breaking. The opaque version-2 continuation binds queue, Review URI, exact Change URI filter, initial upper receipt bound, and last receipt/request key. It does not freeze mutable summaries. A mismatched or malformed scope/token is invalid; a missing or inconsistent public summary is an internal consistency error rather than an omitted row.

Every response has `indexed_only = true`, even an empty final page: retained requests predating the review index, unsupported provider grammars, and malformed submitted URIs may be absent. Those inputs do not gain a new submission rejection rule. Deploy schema before the writer; deploy the reader and generated transport bindings only after their dependencies. Existing exact-Change-URI summary/history APIs and orchestration semantics are unchanged. There is no automatic backfill, outbound identity lookup, or persisted Review object.

## Consistency

The request log remains the append-only audit record. The authoritative summary is an eventually consistent view of its winning current state.

List and request-summary retrieval read the same authoritative projection. List membership may lag until the receipt key is written; retries repair partial writes. Separate calls and per-item reads are not a shared snapshot and may observe different lifecycle versions. Neither API reconciles logs during reads.

Request context has a stronger guarantee than status convergence: the authoritative receipt is persisted before the request is published to the orchestrator. Public lookup keys are activated only by `accepted` or a later lifecycle state. Once a receipt key is visible, its authoritative summary has complete queue, sqid, change URIs, and receipt time.

## Compatibility and Rollout

No existing SQL table requires an in-place breaking modification. The request log remains unchanged, and the new query patterns use additive gateway-owned read models.

There is intentionally no backfill from orchestrator working state or historical request logs. Deployments may create the new stores empty and begin populating them for new Land requests. This creates a behavioral cutoff: requests received before rollout are not guaranteed to resolve through the new request-summary implementation or appear in `List`.

The request-summary RPCs replace the former polymorphic Status shape with explicit ID and change-URI lookups. This is a source-breaking API change. The List RPC is additive.

## Rejected Alternatives

### Put Request Context in Every Log Entry

Repeating queue and change URIs in every append-only row increases write volume and still does not provide a direct queue or URI query path. Immutable context belongs in the summary and reverse-mapping read models.

### Materialize List at Read Time

Scanning request logs, grouping by sqid, and reconciling each group makes latency and database work grow with log history. It also cannot efficiently find requests by queue because queue is not part of the log key.

### Use One Store with Secondary Indexes

A single summary store indexed by queue and each change URI is awkward because a request has multiple URIs, and it makes backend contracts depend on secondary-index capabilities. Separate query-shaped stores keep each operation expressible as a key lookup or bounded ordered scan across SQL, key-value, and document implementations.

### Filter List by Current Status

Filtering the existing queue receipt scan would require server-side filtering outside the storage contract or produce sparse and misleading pagination. Efficient filtering requires a separate mutable membership projection keyed by queue, status, receipt time, and sqid. The first version defers that projection.

### Let List Accept Sqid or URI

Sqid lookup and the small URI submission-history lookup belong to the request-summary RPCs. `List` has one purpose: enumerate queue receipts in a bounded time range. Keeping these contracts separate gives each storage operation one predictable access pattern.
