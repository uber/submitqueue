# Stovepipe Project Status APIs

## Summary

`GetProjectStatusByID` and `GetProjectStatusByURI` expose the current validation status for one request ID or exact commit URI in a queue. The response identifies the validation request, its baseline and lifecycle state, its whole-repository result when one has been recorded, and any project results the implementation exposes.

A project is a consumer-defined deployable or consumable unit in the repository. The API does not define how projects are discovered, how validation work is selected, or how a project result is derived. Those are integration responsibilities outside this contract.

The API is the durable source of truth for validation status. Lifecycle notifications are advisory: consumers can reconcile missed or duplicate notifications by querying either endpoint.

## Contract

The request and response fields have the following API-level meaning. The published protobuf is the authoritative field-level contract.

| Request field | Required | Meaning |
| --- | --- | --- |
| `queue` | Yes | Identifies the queue in which to find the validation request. |
| `request_id` | ID lookup | Canonical positive decimal request ID returned by `Ingest`. |
| `change_uri` | URI lookup | Identifies the exact commit URI under validation. |
| `projects` | No | Consumer-defined project IDs whose results are requested. When omitted or empty, returns recorded project results, most broken first. |
| `page_size` | No | Limits one page of results for the requested projects. |
| `page_token` | No | Continues a previous page of results for the requested projects. |

| Response field | Meaning |
| --- | --- |
| `request_id` | Identifies the resolved authoritative validation request. |
| `queue`, `change_uri`, `base_uri` | Return the validated scope and incremental-validation baseline. |
| `request_state` | Returns the request's public lifecycle state. |
| `updated_at_ms` | Records, in Unix milliseconds, the newest durable lifecycle or result record represented by the response. |
| `repository_breakage_degree` | Returns the whole-repository result when it is durably recorded. |
| `project_results_complete` | Indicates whether the implementation has durably finished producing results for the supplied project IDs. |
| `projects` | Returns recorded results for requested project IDs in the supplied order, or recorded project results ordered by descending breakage degree, then ascending project ID when none are supplied. |
| `next_page_token` | Continues requested-project result pagination when another page exists. |

`request_state` is a stable public lifecycle vocabulary: `accepted`, `processing`, `succeeded`, `failed`, `cancelled`, or `superseded`. Clients must tolerate a future value. A terminal request state does not by itself mean that project results are complete.

Repository and project breakage degrees are independent projections. A degree is on `[0.0, 1.0]`: `0.0` is green and any value above `0.0` is not green. An absent degree means no durable result exists; it must never be interpreted as green. The API does not derive one scope's degree from another scope's results. `updated_at_ms` is derived only from durable lifecycle and result records.

| Response data | Durable source |
| --- | --- |
| Request identity, baseline, and lifecycle | Durable request summary |
| Repository breakage degree | Repository validation fact |
| Project results | Implementation-defined project-result records |
| Project completion and pagination | Completion timestamp in the durable request summary and cursor |

## Request Selection

Both lookups are queue-scoped and use the same durable request summary and validation facts. `GetProjectStatusByID` loads the summary directly by `request_id`. `GetProjectStatusByURI` resolves `change_uri` through its request-URI mapping, then loads the summary. The selected summary must match the queue and request ID, and for URI lookups its URI must match the selector, before validation facts are read.

| Observed state | Result |
| --- | --- |
| ID lookup has no request summary | Not found |
| URI lookup has no request-URI mapping | Not found |
| URI mapping exists but the request summary is not visible | Unavailable and retryable |
| Selector and request summary disagree | Internal consistency error |

The request-URI mapping admits one request per `(queue, change_uri)`, so the endpoint returns one authoritative request. Revalidation support must introduce an explicit authoritative-request rule; it must not silently change this lookup's meaning.

Queue, URI, request ID, and project ID comparisons are byte-exact and are limited to 255 bytes. An empty queue, lookup selector, or individual project ID is invalid. A request cannot contain duplicate project IDs. `page_size=0` selects the default of 50; the maximum is 200. Request IDs use the same canonical positive decimal format as `Ingest` and request-history lookups. Page tokens are opaque and bound to the selected request and requested project list; either endpoint can continue a page for the same queue, request, and projects.

## Project Results and Pagination

The caller may supply the project IDs for which it wants recorded results. The API does not define project discovery, validation selection, or attribution. A project absent from the response has no universal meaning and consumers must not infer that it is green.

When project IDs are supplied, the response includes only results for those IDs, in the supplied order, and paginates that list. An implementation may record results for every requested project, only requested projects with a non-green result, or another documented subset.

With no project IDs supplied, the response lists recorded project results by descending breakage degree, then ascending project ID, excluding the repository fact. If the result for the cursor project is missing, the API returns an error. Results are a live view; restart pagination to discover facts recorded before the cursor.

Each project result is an immutable validation fact keyed by queue, commit URI, and project ID. A result must identify the selected request. `project_results_complete` is false until the implementation has durably finished producing results for the supplied project IDs; a completed empty set is valid. Abandoned recording also completes result production; missing project results remain unknown, and `record_abandoned` history explains the abandonment.

Callers use `project_results_complete`, rather than the presence or absence of an individual project result, to determine whether the implementation has finished producing results for the requested projects. `next_page_token` is empty only on the final page. A terminal lifecycle notification is emitted only after the repository result and any applicable project completion record are durable. If notification delivery fails, consumers can recover the same result through either endpoint.

## Implementation

Both endpoints return durable lifecycle summaries, the whole-repository fact when present, and recorded facts for requested projects in paginated request order, or recorded project results by descending breakage degree then ascending project ID when none are requested. `project_results_complete` is true when the durable request summary has a positive `project_results_completed_at_ms`, projected from a retained `project_facts_recorded` or `record_abandoned` event. The first projected completion timestamp is preserved when both events exist. Abandonment leaves recorded facts and project counts unchanged. The record stage writes `project_facts_recorded` after all project facts and ordering mappings, including a successfully resolved empty set. The record DLQ retains `record_abandoned` when production stops. Both paths persist completion before publishing a terminal hook. The materializer persists the completion timestamp before the record stage continues, without changing lifecycle state or request version. Duplicate delivery repairs a failed projection using the original event timestamp, and subsequent state projections preserve completion. The API reads the summary before loading facts and includes its completion timestamp in `updated_at_ms`, without an additional event lookup. Missing completion remains false. Missing facts are omitted; an explicitly recorded zero degree remains present. `updated_at_ms` is the maximum timestamp of the summary and the facts represented on the page.

A dedicated ordering mapping makes listing a bounded primary-key range read, not a sort over all facts. Listing reads at most `page_size + 1` ordering mappings and hydrates only the returned facts, plus the cursor fact on continuations. The continuation token identifies the last project; its immutable fact supplies the degree needed to resume this ordering.

## Nearest Green Change

The protobuf defines the contract below. Until the read controller is wired, the server returns `Unimplemented` for this RPC.

`GetNearestGreenChange` accepts `queue`, `change_uri`, and `project`. It returns the first indexed change at or after the requested change on the queue's ordered trunk with an explicit zero-degree fact for that project. Its `change_uri` can be passed directly to `GetProjectStatusByURI`; `request_id` identifies the validation. Both URIs are opaque identifiers of immutable source-control changes, not branch names or pending reviews. The input need not have been ingested. A project can pass in a failed batch, and a missing project result is not a pass. The lookup does not carry forward earlier results or translate off-trunk changes, such as pre-squash Git commits.

For example, if changes `B` and `C` both come after `A`, and `payments` passes at `B` while `search` first passes at `C`, a lookup from `A` returns `B` for `payments` and `C` for `search`. `A` need not have its own request.

Project analysis publishes an index job after project completion and the repository-recording handoff. The worker reads the request’s durable project facts and indexes explicit passes in `green_project_by_position`, keyed by `(queue, lineage, project, position)`. Replay repairs partial writes without re-running project analysis. Projection outages delay the lookup, not repository recording. The lookup resolves the desired URI through source control, seeks to the first row at or above its position, and reads that row’s fact. Unknown or off-trunk URIs return `NotFound`.

The index starts empty at rollout and on each incompatible trunk rewrite. It fills as new validations record explicit project passes; historical facts remain queryable by exact change URI, but are not backfilled into this index. An empty successful response means there is no indexed match yet, not that the project failed or has never passed. A later indexed head can become visible before a nearer one.

Before enabling the API on a production queue, measure trunk-position resolution for old and un-ingested changes as well as the tip. Monitor projection queue age, write latency, and row growth; a wide validation writes one index row per passing project. Inactive lineages are excluded from lookups but are not automatically pruned.

## Errors and Authorization

- Invalid selectors, an invalid project ID, duplicate project IDs, or malformed page tokens are user errors.
- An unknown queue-scoped request ID or commit URI is not found.
- A request-URI mapping whose summary is not visible is retryable.
- A selector and summary that disagree, a result belonging to another request, or a completion record with a missing project result is an internal consistency error.
- Authorization follows the queue policy applied to other Stovepipe reads. A commit URI or request ID does not bypass queue access control.

## Testing

The initial implementation must test request selection, queue isolation, the request visibility race, absent versus green repository facts, lifecycle projection, and invalid selectors.

The project-result rollout additionally tests requested-project filtering, pagination and token binding, incomplete versus completed results, duplicate delivery, recovery after a partial write, and an unknown future lifecycle value.
