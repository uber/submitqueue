# Runway Workflow

Runway is the landing service: it owns VCS operations — mergeability checking and landing — on behalf of SubmitQueue. Runway is a single service (the domain *is* the service): it subscribes to two inbound topics (`merge-conflict-check`, `runway-merge`) and publishes results to two outbound topics (`merge-conflict-check-signal`, `merge-signal`). It is a consumer-only service with no gateway; work arrives via topic queues and results leave via topic queues.

## Merge-conflict check and merge

The two queues are the same shape but different commit semantics:

- **merge-conflict-check** is a dry run. A merge request carries an ordered sequence of steps (changes + merge strategy). Runway performs a read-only trial merge and publishes per-step mergeability results back.

- **merge** is the committing version. A merge request carries the same payload but Runway commits the result and reports the revisions it produced (per-step output IDs).

- **promote** is a special `PROMOTE` strategy on the `merge` queue: it pushes a commit to a ref as-is (`--ff-only`). The primary use case is forwarding a landed SHA from `main` to `verified/main` without creating a new merge commit.

These are independent input-output flows. A merge-conflict check can run without a merge ever running, and a merge does not depend on a prior check.

## Branch serialization

The partition key `repo/target` on both inbound topics serializes all VCS operations for a given branch. The message queue delivers messages with the same partition key to the same consumer in order, so at most one merge-conflict check or merge operation is in flight for any given branch at any time.

The outbound topics partition by SubmitQueue queue name, matching SubmitQueue's fan-out model where state updates for the same queue are serialized.

## Workflow

```
                  ┌─────────────────────────────────────────────────────┐
                  │              submitqueue orchestrator                │
                  └──────────┬───────────────────────────┬──────────────┘
                             │                           │
                   MergeRequest (dry run)      MergeRequest (commit)
                             │                           │
                             ▼                           ▼
               [merge-conflict-check]              [runway-merge]
                             │                           │
                merge-conflict-check ctrl          merge ctrl
                        (read-only)            (apply + commit)
                             │                           │
                        MergeResult                 MergeResult
                             │                           │
                             ▼                           ▼
            [merge-conflict-check-signal]       [merge-signal]
                             │                           │
                             ▼                           ▼
                  ┌──────────┬───────────────────────────┬──────────────┐
                  │  merge-conflict-check-       merge-signal ctrl       │
                  │  signal ctrl              (update batch state,       │
                  │  (update request            fan out to conclude)     │
                  │   mergeability)                                      │
                  │              submitqueue orchestrator                │
                  └─────────────────────────────────────────────────────┘
```

## Per-controller summary

| Controller | In | Out | One-line role |
|---|---|---|---|
| **merge-conflict-check** | MergeRequest | MergeResult -> merge-conflict-check-signal | Dry-run merge: check mergeability of ordered steps against the target branch (read-only) |
| **merge** | MergeRequest | MergeResult -> merge-signal | Apply, commit, and report per-step output IDs |

The merge-conflict-check controller always publishes a result — even when all steps are mergeable — so SubmitQueue receives a definitive answer. On infrastructure error it nacks for retry.

The merge controller publishes a conflict result (and acks) when the merge detects a conflict; SubmitQueue handles rebatching. On infrastructure error it nacks for retry. On success it publishes per-step outcomes (output IDs of the revisions produced) so SubmitQueue can update its request state.

## Terminal failures and dead-lettering

Runway is stateless and the sole responder on the client's correlation id: SubmitQueue records the in-flight work before publishing and waits for exactly one `MergeResult` echoing that id. Every request must therefore resolve to a result — success or failure — or the client waits forever.

Failures split into two classes:

- **Named terminal outcomes** — a merge conflict, an invalid request (an unknown/unsupported strategy, a malformed change URI, or an invalid `PROMOTE` composition), or a merge the backend rejected without calling it a conflict (a `PROMOTE` target the branch moved past, a merge GitHub reports as failed). These can never succeed on retry, so the controller publishes a `FAILED` `MergeResult` (with a reason) and acks, rather than nacking. The merger surfaces them as the `ErrConflict` / `ErrInvalidRequest` / `ErrRejected` sentinels; `IsTerminal` is the single classification point. Only `ErrConflict` is classified as `FAILURE_KIND_CONFLICT`.

- **Infrastructure faults** — fetch/network/auth failures, a push rejected for a reason other than a moved tip, and so on. These are nacked for retry.

An infrastructure fault that never recovers would exhaust retries and dead-letter. Because nothing consumed those dead-letter topics, such a request produced no signal and left the client's correlation id unresolved. Runway closes that gap with a **DLQ reconciler**: a dedicated consumer subscribes to the inbound topics' `_dlq` queues and, for each dead-lettered request, republishes a terminal `MergeResult` (echoing the correlation id) to the corresponding signal topic. Unlike the SubmitQueue/Stovepipe DLQ reconcilers it writes no entity state — the signal is the resolution. It runs under an always-retryable error policy so a transient publish failure retries indefinitely rather than dead-lettering again. A payload that cannot even be decoded carries no correlation id and is dropped.

A dead-lettered check never wrote anything, so its result is always `FAILED`. A dead-lettered merge may have landed, because the push comes before the answer. The reconciler therefore asks the merger (`HasLanded`, which writes nothing to the target) and reports `SUCCEEDED` when the merger finds the request on the target and `FAILED` otherwise. The merger can miss a request that landed, for example when later commits edited the same lines. When the check fails, for example because the remote is unreachable, the delivery is retried up to a fixed delivery count, which failed publishes also use up, and then answered `FAILED` with that reason.

Together these guarantee the client's correlation id always resolves: the primary controllers handle what they can name, and the reconciler is the backstop for everything else.

## Idempotency

Runway has no persistent state — no request store, no job store, no database. Idempotency is achieved through the VCS contract: merge detects already-pushed changes (revisions reachable from HEAD) and treats them as already-landed. Merge-conflict check is read-only and naturally idempotent.

Each step of a committing merge lands atomically and in order, and the merge stops at the first step that fails: ordering cannot be guaranteed past a failure, so later steps are not attempted, and the steps before it stay landed and are reported in the `FAILED` result. A retried redelivery therefore finds the steps that landed already on the target and skips them.

## Ownership by service

### Runway

Runway is a single service. It subscribes to two inbound topics (`merge-conflict-check`, `runway-merge`), performs VCS operations through a pluggable extension, and publishes results to two outbound topics (`merge-conflict-check-signal`, `merge-signal`). It owns no persistent data.

### Shared: the messaging queue

Runway communicates with SubmitQueue only through the messaging queue. The contract is owned by Runway and published under `api/runway/messagequeue/`; both inbound and outbound topic keys live there. SubmitQueue publishes `MergeRequest` messages and consumes the `MergeResult` signals.
