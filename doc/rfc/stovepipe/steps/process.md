# Process stage

`process` is the first pipeline consumer after ingest. For each newly accepted head it decides *how* to validate (incremental since last-green vs. full monorepo), enforces per-Queue concurrency, coalesces a backlog of heads down to the latest, and publishes the winner to `build`. See [workflow.md](../workflow.md) for where it sits in the pipeline.

It handles everything *before* the first build is triggered: it does not run builds, parse URIs, or record greenness.

## Input, partitioning, and the single-writer property

Ingest publishes a `ProcessRequest` (request id only — producer and consumer share the store) to the process topic, **partitioned by Queue name**. Two consequences the design relies on:

1. **One partition per Queue**, and `BatchSize = 1` (strict serialization; see [sql-queue-rfc.md](../../sql-queue-rfc.md#strict-serialization-opt-in)) — so at most one `process` invocation runs per Queue at a time. The read-modify-write on the Queue row (gate check, count increment) is therefore race-free **without** a transaction, the same property SubmitQueue's `validate` gets from per-queue partition leasing.
2. **`process` is not the only Queue-row writer.** `ingest` stamps `latest_request_id` (the request id of the newest accepted head, not a URI; see [Backlog coalescing](#backlog-coalescing)) and `buildsignal` releases slots when a build goes terminal, then advances the `last_green_uri` bookmark for a successful Request. They touch different fields under optimistic-locking CAS, so concurrent writes converge instead of clobbering.

## Process algorithm

For a delivery carrying request id `R`:

```
1. Load Request R from the request store.
   - not found -> non-retryable (storage is read-after-write consistent; see [storage README](../../../../stovepipe/extension/storage/README.md)).
2. If R.State is terminal (superseded / succeeded / failed / cancelled):
   - ack and return (idempotent no-op).
3. If R.State is processing (strategy already recorded):
   - re-announce validation start and re-publish R to build, ack, return.
4. R.State is accepted. Load the Queue row Q.
5. Coalesce: if R.build_strategy is not full and CompareRequestID(R.ID, Q.latest_request_id) < 0:
   - a newer head exists -> mark R superseded, ack, return. (No slot consumed.)
6. R is the latest head or explicitly full. Gate: if Q.in_flight_count >= max_concurrent (from queue config; see below):
   - defer (hold the delivery) -> re-check on redelivery until the slot frees (admit) or a newer head supersedes an ordinary request. See [Waiting for a slot](#waiting-for-a-slot).
7. Admit R:
   a. Honor an explicit full strategy; otherwise derive strategy + baseline (see "Build-strategy decision").
   b. Register the tracking job, then CAS the Queue version to revalidate this head.
      - version conflict -> hold for immediate redelivery, rechecking the head and gate from step 1.
   c. CAS the Request: accepted -> processing, persist build_strategy + base_uri.
      - lost to another writer (no longer accepted) -> ack; that writer owns the outcome and nothing is counted.
   d. CAS the Queue row: in_flight_count += 1, reloading and retrying on a version conflict without re-gating.
   e. Materialize the processing state and admission logs; the admission publishes validation start (see "Hooks").
   f. Publish R to build.
   g. ack.
```

Step 5 runs before the gate: an accepted intermediate head without an explicit full strategy is superseded even when all build slots are occupied, because superseding consumes no slot. Accepted full requests remain eligible and wait for capacity.

Step 7b reserves the request's place in [issue tracking](../../../../stovepipe/controller/issuetrack/README.md#validation-order) before its build can start. The Queue-version CAS checks that no newer head overtook the registration. If the request is superseded before admission, its tracking job is acknowledged without updating issues.

## Build-strategy decision

To admit a Request (step 7a), `process` first honors an existing full strategy with no baseline. Otherwise it reads the Queue's **last-green URI** and asks the same `SourceControl` implementation ingest uses:

1. **No** last-green URI (cold start) → **full**, no baseline.
2. Last-green URI present → call `SourceControl.IsAncestor(lastGreen, R.URI)`:
   - **true** — fast-forward: **incremental-since-green**, baseline = last-green URI; `build` validates only the delta.
   - **false** — history rewrite (force-push, rebase): **full**, no baseline. The stale bookmark must not be a build baseline.
   - **`ErrNotFound`** — a URI isn't on the ref (ancestry uncertainty). A full build is always a valid superset, so fall back to **full** and log a warning; not a retryable error.
   - **any other error** (connection/timeout) — return it raw; the consumer's classifier decides retryability (see [errs](../../../../platform/errs/README.md)).

Strategy and baseline are **immutable once processing**: a redelivery sees `processing` at step 3 and never re-derives them. `SourceControl` owns ancestry; `process` never parses a URI.

## Per-Queue concurrency gate

Validation is expensive and shares a baseline, so heads arriving while an earlier one runs `build → buildsignal → record` must not all start builds at once.

**Runtime state** lives on the Queue row; the **concurrency cap** does not — it is deployment configuration, resolved at gate-check time the same way SubmitQueue separates `storage` from `queueconfig` (see [submitqueue/extension/queueconfig/README.md](../../../../submitqueue/extension/queueconfig/README.md)): pipeline stages read mutable state from the store and read knobs like `max_concurrent` from a config `Store`. Config is not written by ingest/process/record and does not need optimistic locking.

| Source | Field | Meaning |
|---|---|---|
| Queue row | `last_green_uri` | Bookmark `buildsignal` advances on a successful build; empty until first green. |
| Queue row | `in_flight_count` | Requests past `process` and not yet terminal. `process` increments on admit; `record` (or DLQ reconciliation) decrements on terminal. |
| Queue config | `max_concurrent` | Cap on concurrent in-flight validations. **Default 1** in the shared stage configuration; optional shared and per-queue overrides live under the process stage configuration. |

A slot is held from admit until the build goes terminal (`process → build → buildsignal`), not just while `process` runs. It is released when the Request reaches **any** terminal state and `in_flight_count` is decremented — `buildsignal` recording the build's outcome, success *or* failure, or the DLQ reconciler forcing a terminal `failed` (see [integrity](#in_flight_count-integrity)). A build *failure* frees the slot just like a success; only a Request that never terminates keeps its slot.

**Liveness — a stuck Request wedges the whole Queue.** The slot is shared per-Queue, so a Request admitted but never driven terminal holds the only slot and stalls the whole Queue. The fail-closed path in [workflow.md](../workflow.md#fail-closed-on-unprocessable-work) prevents this: every admitted Request terminates — `build`/`buildsignal` errors retry to `MaxAttempts`, then dead-letter, and the DLQ reconciler forces a conservative terminal `failed`, freeing the slot. Residual risk is operational: a **poison DLQ message** the reconciler can't process loops forever (it runs always-retryable), wedging that Queue until an operator removes it. The gate makes the blast radius the whole Queue, not one Request — monitor and alert on the DLQ.

**Future alternative — time-bounded leases.** To self-heal instead of relying on operator cleanup, `in_flight_count` could become a set of `{owner, expires_at}` leases: the gate counts only unexpired leases, terminal transitions drop the owner's lease, and a leaked lease is reclaimed on expiry — bounding any stall to a `max_validation_ms`. A *list* of leases would also generalize to `max_concurrent > 1`. Deferred; `in_flight_count` plus the fail-closed path is enough for MVP.

`max_concurrent` is a scalar, and `= 1` is an MVP simplicity choice, **not** a correctness requirement — see [Raising `max_concurrent`](#raising-max_concurrent-speculative-validation).

## Raising `max_concurrent` (speculative validation)

Setting `max_concurrent = N > 1` overlaps validations to start work sooner, and it is **safe** — because Stovepipe validates **already-landed, linear trunk heads**, not pre-land candidates. Successive commits (`G0 → A → B → C …`) each contain everything below them, so validating `G0..B` already tests A+B together. (A pre-land queue serializes to catch "two changes green alone, broken combined"; that risk isn't present here.) A green result for head `H` on baseline `B` is an immutable property of `H`, true no matter where last-green moves afterward.

The scheme: each admit pins its baseline to last-green *at admit time*; a green head is adopted even if last-green has since advanced. A late green result is either the newest (adopt) or already behind the pointer (**moot** — dropped, never a regression).

Correctness rests on four rules, all with MVP primitives already in place:

1. **Pin to last-green at admit** — a known-green baseline, which `process` already reads.
2. **Advance last-green by ingest order, monotonically** — `buildsignal` adopts the highest-counter green (per `CompareRequestID`) and never regresses. (Free at N=1, since verdicts land in order; explicit at N > 1.)
3. **Coalesce to the latest N** instead of the latest 1 — otherwise intermediates are superseded on sight and nothing overlaps.
4. **Fall back to serial on a rewrite** — the linear/superset property is what makes "adopt highest green" sound; rewrites already force a full build with no baseline.

The only cost is speculation: a build on an older baseline re-tests deltas a concurrent build already greened past — correct but wasteful, growing with how far the baseline lags. Bounding that lag ("drain before adopting a new baseline") is a **cost governor, not a safety gate**. It inherits, but doesn't worsen, the incremental-build soundness assumption already used at N=1.

So per-baseline concurrency isn't an unsolved semantics problem — it's speculative validation with a lag-bounded baseline. It's deferred only for the per-lineage bookkeeping (rules 2–4, derivable from request-id ingest order + `Request.BaseURI`) and a coalesce-latest-N policy, neither of which the MVP forecloses.

## Backlog coalescing

While a validation runs, ingest keeps admitting newer heads (distinct Requests, deduped on `(Queue, URI)`). Ordinary requests coalesce to the **latest** head; accepted requests with an explicit full strategy remain eligible even when newer heads exist. A full override stays on its selected request and does not grant admission priority.

"Latest" is the **monotonic ingest order**, not VCS history:

- Ingest mints IDs from a durable per-queue counter and stores each value as its canonical decimal string. The numeric value is the order key (higher = later ingest = newer head); there is no separate `Sequence` field on `Request`.
- Ingest also CASes `Queue.latest_request_id` to the accepted request's id when it is newer (via `CompareRequestID`) — the **out-of-band latest pointer** (a request id, distinct from `last_green_uri`) that makes coalescing a single-row comparison.

Why not `SourceControl.History`: a history walk is expensive, and after a rewrite the superseded URIs may be off-ref entirely — exactly where history order is meaningless. Ingest order authoritatively says which head we learned of last.

**Why not `SourceControl.Latest`** (rejected): comparing `R.URI` to the live ref head leaks work outside the ingested set. The ref moves whenever a commit lands — independent of what the poller reported or ingest minted — so whenever it is ahead of the newest Request, *every* Request differs from `Latest` and is superseded, admitting nothing and chasing a commit `process` was never handed. Invariant: **`process` only validates a commit ingest identified.** Ingest order is defined over exactly that set; `Latest` isn't. Nor can `counter.Peek` stand in: ingest spends a counter value on a dedup race-loss, so the highest *minted* counter can exceed the highest *real* Request's — an equality test against the pointer would never match. Stamping `latest_request_id` only after a successful request create keeps it aligned.

Ordering caveat: `counter.Next` doesn't guarantee assignment order, so under concurrent same-Queue ingest (rare — one serial poller) "highest sequence" may not equal "most recently reported". They agree in practice, and a rare inversion self-corrects next poll. Acceptable for MVP.

**The pointer prevents deadlock.** A held head blocks its partition while waiting, so `process` can't learn of newer heads *from the stream* during that wait. The waiter re-reads `latest_request_id` from the Queue row on every wake-up (step 5), so a stale waiter still supersedes correctly. Ingest stamps the pointer independently of the partition (see [Backlog coalescing](#backlog-coalescing)).

**Progress (no starvation).** Superseding is always forward motion toward the newest head, and the newest head is never superseded (nothing is newer). So as long as `process` supersedes faster than ingest adds heads — it does, since superseding is a CAS + ack with no build, far cheaper than the poll cadence — a build always starts; a high commit rate just coalesces more intermediates away.

Superseded Requests reach an explicit terminal `superseded` state, so "not yet validated" is never confused with "skipped for a newer head".

## Concurrency lifecycle

The gate is **not** tied to `process` returning; a slot taken at admit is held until Phase 1 terminates at `record` (or DLQ reconciliation).

**Rules**

1. **One slot per in-flight validation** (MVP: one per Queue). `process` increments `in_flight_count` on admit; `record` decrements on terminal.
2. **No skip-ahead while in-flight.** The latest head waits for a slot until the running validation completes; it never preempts.
3. **Ordinary intermediates are superseded on sight**, gate open or closed — no slot consumed (step 5).
4. **Coalesce-to-latest except explicit full requests.** When a slot frees, an eligible waiting request is admitted.
5. **The cycle repeats** for whatever accumulated during the previous validation.

**Worked example** — Queue `monorepo/main`, `max_concurrent = 1`, poller reporting heads A→F:

1. **A** admitted (`in_flight_count = 1`), published to `build`.
2. While A runs, **B**, **C**, **D** are ingested (`latest_request_id = D.id`).
3. B: older than D → **superseded** (acked), though A is still in flight. Same for **C**. D is latest but the gate is closed → **waits for slot** (held).
4. A's build finishes → `record` records A's greenness, `in_flight_count → 0`.
5. D's re-check → gate open, D still latest → **D admitted**, published to `build`.
6. While D runs, **E**, **F** ingested (`latest_request_id = F.id`). E superseded on sight; F waits for slot.
7. D completes → slot frees → **F admitted**.

A, D, F each get a full cycle; B, C, E end `superseded`. No intermediate is validated individually — intentional for MVP.

**What does not happen**

- `process` returning does **not** free a slot — only `record` (or DLQ reconciliation) does.
- A newer head does **not** preempt an in-flight validation.
- Deferred messages are **not** failed or dead-lettered — they wait for the gate (see [Waiting for a slot](#waiting-for-a-slot)).

## Hooks

Admitting a request is when the rest of the company can learn "validation of this commit has begun". The request-log materializer publishes that as a `HookEvent` for the retained `admitted` occurrence on Stovepipe's durable `hook` topic — the same seam `record` uses to announce the outcome. The mechanics (envelope, delivery promise, per-domain dispatcher stage, `hook_dlq`) are settled in [hook-framework.md](../../hook-framework.md); this section covers only what admitting has to decide.

The event type is `validation.repository.started`. Its payload names the Queue and the Request and nothing else, exactly as the terminal events in [record.md](record.md#hooks) do: a hook resolves the commit, the chosen strategy, and the baseline from the request store rather than reading a snapshot off the wire.

Published after the admit CAS and before the publish to `build`:

```
register tracking → validate Queue version → CAS accepted -> processing → materialize admission and enqueue its HookEvent → publish to build → ack
```

After the CAS because the payload names the Request rather than snapshotting it, and the two facts a start event exists to carry — the scope it chose and the baseline it builds on — are written by that very CAS. A hook that reloads the Request must not find it still `accepted` with neither set. Before the build publish because the announce is the cheaper of the two to retry: a failed announce leaves nothing downstream to undo, whereas announcing after the build publish would make a failed announce force the redelivery to re-publish a build that was already accepted.

Only an admit announces. A Request that coalescing supersedes never reaches step 7, so it produces no start event — and a start event is not a promise that a verdict follows, since an admitted Request can still be cancelled or driven to a fail-closed outcome. Consumers pairing a start with an end must tolerate a start that never gets one.

## Idempotency and at-least-once delivery

Every branch is safe under redelivery:

- **accepted, no strategy** → full admit path. A crash before the request CAS may leave a tracking registration, but no admitted request. Redelivery re-runs the gate and admission using the same registration identity.
- **processing** → re-materialize admission and its start event, re-publish to `build`, ack. Tracking registration already succeeded before the processing transition, so it is not repeated. Stable message IDs make repeated hook and build publications idempotent. Re-announcing repairs an admission that persisted the state but failed before publication.
- **terminal** (superseded / recorded) → ack, no-op.
- **deferred (waiting for slot)** → no state or count change; pure deferral (re-enters when the held delivery comes due).

The window to handle is "state `processing`, count not yet incremented". Admit does the state transition and the increment as two ordered CAS writes, and a crash between them leaves the count low by one rather than high (see integrity below).

## `in_flight_count` integrity

`in_flight_count` is a cache; the source of truth is **the set of non-terminal Request rows for the Queue**. `Queue` and `Request` are separate entities with no cross-entity transaction, so the admit's two writes cannot be atomic, and their order picks the direction the count can drift. Admit writes the request first: the `accepted → processing` CAS *is* the admit, and the increment follows it.

1. **The count is a lower bound on in-flight validations, with one stalled-delivery exception.** A crash or hard failure after the request CAS and before the increment leaves an admitted Request uncounted. Its redelivery reads `processing`, takes step 3, and never increments, so the Queue over-admits by one until the drift clears. No slot is counted for a Request that is still `accepted`, so a redelivery never finds the gate closed by its own claim. The one way the count goes high is a delivery that stalls between the request CAS and the increment for longer than the visibility timeout: its redelivery takes step 3, the build runs to terminal, the zero clamp absorbs the release, and the stalled increment then lands and counts a slot nothing will release. That needs the stall to outlast the redelivery plus a whole validation. A terminal re-check of the Request right before the increment would narrow it to the gap between two reads, at the cost of one extra read per admit; the owner-keyed set (PR #966) closes it.
2. **A low count reconverges at the zero clamp.** Every Request that reaches `processing` is released when it goes terminal (by `buildsignal` or the DLQ reconciler; see [buildsignal.md](buildsignal.md)), whether or not its increment landed. Both release paths clamp at zero, so the release of an uncounted Request is absorbed by the time the Queue drains, and the count returns to the true value.
3. **The gate is best-effort.** It is a read of the count, not part of the increment's CAS, so two deliveries for different heads that both read an open gate before either increments are both admitted, over-admitting by one transiently. The per-Queue partition normally serializes `process` deliveries (see [the single-writer property](#input-partitioning-and-the-single-writer-property)), so the overlap this needs is rare.

Over-admission by one is the failure mode this pipeline prefers to a wedge, here and in the release paths.

An exact count needs per-request slot ownership on the Queue row: an owner-keyed set of request ids (PR #966) that the gate counts and each terminal transition removes from, at the cost of a schema change. A count leaked high before this design (a slot claimed by a Request that never reached `processing`) cannot be told apart from a live one, so a Queue already wedged that way needs a one-time operator reset of `in_flight_count`.

## Edge cases

- **Re-ingest of a superseded URI.** Ingest dedups on `(Queue, URI)` and returns the existing (now terminal `superseded`) id; `process` acks it as a no-op (step 2). Correct: a URI is only superseded for a *strictly newer* head, so re-validating it is never wanted.
- **Gate closed, no newer head.** The single latest head waits for a slot until the in-flight validation completes — the steady state, not an error.
- **Head equals last-green.** `IsAncestor(lastGreen, R.URI)` with `R.URI == lastGreen` is degenerate; treat as already-green, or (simpler) run an incremental build with an empty delta. Left to `build`.
- **Queue row missing.** First head for a Queue: ingest get-or-creates the row with defaults (`in_flight_count = 0`, empty `last_green_uri`). `process` treats a missing row as non-retryable — storage's read-after-write guarantee means ingest's write is already visible by the time `process` reads it, so a miss is a storage defect, not lag.

## Entity model

### Queue (new persisted entity)

Runtime coordination only — fields the pipeline writes under CAS:

| Field | Role | Written by |
|---|---|---|
| `name` | Stable logical id (`monorepo/main`); the string ingest accepts | ingest (create) |
| `last_green_uri` | Bookmark; empty until first green | buildsignal |
| `in_flight_count` | Active Phase 1 validations | process (+1), record/DLQ (−1) |
| `latest_request_id` | Request id of the newest head ingest accepted | ingest |
| `version` | Optimistic-locking version | all writers |

Per-queue knobs such as `max_concurrent` live outside this row — see [Per-Queue concurrency gate](#per-queue-concurrency-gate).

### Request (additions to the existing entity)

| Field | Role |
|---|---|
| `ID` | Canonical decimal string, unique within `Queue`; its numeric value is the ingest-order key for coalescing |
| `BuildStrategy` | `incremental_since_green` \| `full`; immutable once set by `process` |
| `BaseURI` | Last-green URI used as the incremental base; empty for full builds |

**States** (extending today's `accepted`-only machine):

| State | Meaning | Terminal? |
|---|---|---|
| `accepted` | Ingested, awaiting `process` | no |
| `processing` | Admitted; strategy recorded; build in flight | no |
| `superseded` | Skipped by coalescing for a newer head | **yes** |
| *(owned by buildsignal)* succeeded / failed / cancelled | Phase 1 build outcome | **yes** |
| *(later)* building, recording, … | Finer states as downstream stages need them | — |

Transitions use the repo's optimistic-locking pattern: compute `newVersion = oldVersion + 1`, call `RequestStore.Update(ctx, req, oldVersion, newVersion)`, assign `req.Version = newVersion` only on success (see [storage README](../../../../submitqueue/extension/storage/README.md) and [AGENTS.md](../../../../AGENTS.md)).

## Storage contract additions

New key/value-shaped operations (single-key reads/writes, no server-side filtering or aggregation):

- **`QueueStore`** (new): `Create(ctx, queue)`, `Get(ctx, name)`, and `Update(ctx, queue, oldVersion, newVersion)` (CAS). Callers orchestrate get-or-create; ingest CASes `latest_request_id`; `process` CASes `in_flight_count`; `record` CASes `last_green_uri` + `in_flight_count`.
- **`RequestStore`**: no new methods — the added `Request` fields ride the existing `Create`/`Update` CAS.

No "list requests by queue/state" query is introduced; coalescing uses the single-row `latest_request_id` pointer instead, keeping the contract satisfiable by a plain KV backend.

## Waiting for a slot

When the gate is closed, `process` must defer the latest head without admitting it (no `in_flight_count` increment, no publish to `build`). The mechanism is the consumer hold primitive ([consumer-hold.md](../../consumer-hold.md)): the controller records a hold for `gate_wait_delay_ms` and returns success, and the framework postpones the delivery — the same message redelivers after the delay, and the redelivery does not count toward `MaxAttempts`.

Every wake-up re-runs the same **coalesce-then-gate** checks (steps 5 → 6):

1. **Stale? (checked first.)** If `CompareRequestID(R.Queue, R.ID, Q.latest_request_id) < 0`, `R` is no longer latest → supersede it (ack). A newer head is admitted by its own delivery when its slot attempt runs.
2. **Slot free?** If `in_flight_count < max_concurrent` (from config) and `R` is still latest → admit (step 7).

Nothing is admitted to `build` until the gate opens.

**Partition behavior.** A postponed message is a barrier: the queue's partition waits with the held head, and later process messages for the same queue deliver only after it redelivers, in order. Coalescing does not depend on those later deliveries running promptly — `latest_request_id` is stamped by ingest, not by queue consumption, so the waking head reads the Queue row and supersedes itself when a newer head arrived; the intermediates then supersede on sight as the partition drains behind it.

**Walkthrough** — Queue `monorepo/main`, `max_concurrent = 1`, heads A→F:

1. **A** admitted, published to `build` (`in_flight_count = 1`). `process` returns (acks); A continues through `build → buildsignal → record`.
2. **B**, **C** ingested. Their deliveries run behind A's in-flight validation (not behind a gate wait yet) → superseded on sight (step 5), acked.
3. **D** ingested (`latest_request_id = D.id`). D's delivery: latest, gate closed → **hold** (postponed for `gate_wait_delay_ms`; the partition waits behind D).
4. While D waits, **E**, **F** ingested (`latest_request_id = F.id`). Their process messages sit behind D's postponed row — they do not run yet.
5. D's hold expires → D redelivers first, re-reads the Queue row → D is older than F → **supersede D**, ack (partition drains). **E**'s delivery runs → superseded. **F**'s delivery runs → latest, gate still closed → **hold**.
6. A completes at `buildsignal` → `in_flight_count → 0`. F's hold expires → gate open, still latest → **admit F**, publish to `build`, ack.

**Properties.** This section previously weighed two options — park-and-extend-visibility versus ack-and-`PublishAfter` — and deferred the choice to a future consumer primitive. Hold is that primitive, and it dominates both:

- **`MaxAttempts` safe** — a postponed redelivery restarts failure accounting, so waiting never burns retries toward the DLQ; only genuine failures do (park-and-extend risked lease lapses charging retries).
- **No blocked worker, no lease** — the delivery is finalized between wake-ups; no goroutine sits in a renew loop and no visibility lease can lapse mid-wait.
- **No self-publish** — `process` never publishes to its own topic, so there is no message-id minting to dodge the queue's `(topic, partition_key, id)` dedup and no new log row per wait cycle; a failed postpone write lapses into a normal visibility-timeout redelivery, so the wait's liveness is framework-owned rather than riding on an enqueue succeeding.
- **Ordering** — the partition blocks behind the waiting head, so intermediates supersede when the partition drains rather than immediately; correctness rides on `latest_request_id`, not on delivery order.

## Batch consume

Coalescing uses the latest-request pointer one delivery at a time. Intermediates are each delivered once and superseded. The waiting head adds no extra rows — a hold postpones the existing message in place.

If that churn matters at scale, an optional `BatchController` (receiving `[]Delivery` per poll) would let `process` supersede all intermediates in a single tick — an optimization over the single-delivery path that can land later without changing the state machine or storage contract.
