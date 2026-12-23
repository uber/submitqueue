# Case Study 3: Queue Payload Skew, Protojson Enum Collapse, and Lease Handoffs

[← Back to Deployment Design](index.md)

## Summary

- SubmitQueue serializes queue messages as protobuf JSON (`protojson`) with `UseProtoNames: true` on write and `DiscardUnknown: true` on read ([Message Queue Contract](../messagequeue-contract.md)).
- While `DiscardUnknown: true` makes new optional fields safe to ignore, it creates a subtle trap for **proto3 enums**: when a `v2` producer emits a newly added enum string (for example a new `Outcome` or `FailureKind` on Runway's `MergeResult`), a `v1` consumer does not error—`protojson` silently discards the unknown enum string and leaves the Go field at **`0` (`UNSPECIFIED`)**, altering control flow!
- Cross-service queues (`orchestrator` ↔ `runway`, `orchestrator` → `gateway` `log`, `gateway` → `orchestrator` `start`/`cancel`) cross independent deployment schedules, and `delivery.Hold` guarantees messages parked by one binary version are routinely redelivered to another.

---

## Scenario A: Proto3 Enum Zeroing Across Runway and Orchestrator (`api/runway/messagequeue`)

### Context in SubmitQueue

Runway and the SubmitQueue orchestrator are separate services deployed independently, communicating over `merge-conflict-check` / `merge-conflict-check-signal` and `runway-merge` / `merge-signal` using `api/runway/messagequeue/proto/merge.proto`.

`MergeResult` carries two proto3 enums:

```protobuf
enum Outcome {
    OUTCOME_UNSPECIFIED = 0;
    SUCCEEDED = 1;
    FAILED = 2;
}

enum FailureKind {
    FAILURE_KIND_UNSPECIFIED = 0;
    FAILURE_KIND_CONFLICT = 1;
    FAILURE_KIND_INVALID_REQUEST = 2;
}
```

### How Producer-First Deployment Silently Misclassifies Merges

Suppose Runway adds:
1. A new `FailureKind` value: `FAILURE_KIND_TRANSIENT_PROVIDER = 3` (intended to let the orchestrator retry a transient GitHub/VCS rate-limit error instead of failing the user's PR), OR
2. A new `Outcome` value: `OUTCOME_SKIPPED_ALREADY_MERGED = 3`.

If Runway `v2` deploys **before** Orchestrator `v2` (or while Orchestrator has mixed `v1` and `v2` replicas):

1. Runway `v2` processes a merge request and publishes protojson `{"id": "batch-99", "queue_name": "main", "outcome": "OUTCOME_SKIPPED_ALREADY_MERGED"}`.
2. An Orchestrator `v1` replica holds the `merge-signal` partition lease for `"main"` and calls `runwaymq.Unmarshal(delivery.Payload(), &result)` (`DiscardUnknown: true`).
3. In `protojson` with `DiscardUnknown: true`, an enum string `"OUTCOME_SKIPPED_ALREADY_MERGED"` that does not exist in `v1`'s compiled protobuf enum descriptor is treated as an unknown value and **silently decoded as `0` (`OUTCOME_UNSPECIFIED`)**!
4. Orchestrator `v1`'s `landsignal` controller inspects `result.Outcome`: it is neither `SUCCEEDED` nor `FAILED`. It hits the malformed-message branch (`OUTCOME_UNSPECIFIED`), returns a non-retryable error, dead-letters the signal to `merge-signal_dlq`, and `DLQLandSignalController` marks the batch **Failed**—even though the user's commit already merged onto `main`!

Similarly, for `FAILURE_KIND_TRANSIENT_PROVIDER`, `v1` decodes `failure_kind` as `FAILURE_KIND_UNSPECIFIED`, treating a retryable VCS blip as an unclassified failure or vice versa depending on fallback logic.

---

## Scenario B: Changing Field Representation + `delivery.Hold` Version Crossing

### Context in SubmitQueue

Suppose an internal or external queue message replaces `string request_id = 1` with a structured submessage `RequestRef target = 2` (carrying `queue` and `sqid`), and a single release changes the producer to stop populating `request_id` and start populating `target`.

Even within a single service (`orchestrator`), consider what happens during a rolling restart or rollback when `delivery.Hold` ([Consumer Hold](../consumer-hold.md)) or `queuepause` ([Pausing and Unpausing a Queue](../submitqueue/queue-pause-and-unpause.md)) is active:

1. Replica B (`v2`, canary) publishes `{ "target": { "queue": "main", "sqid": "105" } }` (omitting `request_id = 1`).
2. `queuepause` freezes `"main"` for 5 minutes during an incident, or `buildsignal` holds the delivery with `delivery.Hold(5000)`, or Canary `v2` is rolled back to `v1` because of an unrelated metric regression.
3. Replica A (`v1`) acquires the partition lease and consumes the held message from `queue_messages`.
4. `v1` ignores unknown field `target` (`DiscardUnknown: true`) and reads `msg.GetRequestId() == ""`.
5. `v1` classifies an empty ID as a malformed message (non-retryable), sends it straight to `*_dlq`, and terminates Request 105 in `error`!

---

## Resolution via the Three-Stage Protocol

### Rule 1: Consumer-First Rollout for New Enum Values (or Open Strings)

- **Stage 1 (`R1` — Upgrade Orchestrator Consumers First):** Add the new enum value (`OUTCOME_SKIPPED_ALREADY_MERGED = 3` or `FAILURE_KIND_TRANSIENT_PROVIDER = 3`) to `merge.proto`, run `make proto`, implement handling in Orchestrator's `landsignal` and `landconflictsignal`, and deploy Orchestrator `R1` to 100% of replicas **while Runway `R0`/`R1` still never emits the new enum value**.
- **Stage 2 (`R2` — Enable Runway Producer Emission):** Once zero Orchestrator `R0` replicas remain (`peers.orchestrator_min_version` check in `compatibility.yaml`), deploy Runway `R2` to emit the new enum value.
- **Architectural preference:** Where values are open-ended lifecycle vocabularies rather than closed two-state protocol verdicts, follow `submitqueue/core/messagequeue/proto/log.proto`—use `string` fields (`type`, `status`, `event`) rather than proto enums so an unknown string survives unmarshaling intact instead of collapsing to `0`.

### Rule 2: Dual-Populate Replaced Fields Across Queue Boundaries

When replacing `field_old = 1` with `field_new = 2` on any queue message:

1. **Stage 1 (`R1`):** Consumers read `field_new` if non-empty, falling back to `field_old`. Producers **populate both `field_old` and `field_new`** on every published message. (Even if `R1` rolls back to `R0` while messages sit parked under `delivery.Hold`, `R0` reads `field_old` cleanly!)
2. **Stage 2 (`R2`):** Once zero `R0` consumers exist, producers stop populating `field_old` and emit only `field_new` (consumers still accept `field_old` fallback until all pre-`R2` held/backlog messages drain).
3. **Stage 3 (`R3`):** After `queue_offsets` advance past the `R2` cutover offset on every shard/tenant, remove the `field_old` fallback in code, delete `field_old` from the `.proto`, and add `reserved 1; reserved "field_old";`.
