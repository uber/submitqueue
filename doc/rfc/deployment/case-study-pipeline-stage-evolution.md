# Case Study 5: Pipeline Stage Addition, Splitting, and Retirement

[← Back to Deployment Design](index.md)

## Summary

- The SubmitQueue orchestrator defines its asynchronous topology declaratively in `submitqueue/orchestrator/pipeline.go` (`Stages` + `PublishOnlyTopics`), where each `Stage` registers both a primary subscription (`<topic>`) and a paired dead-letter reconciler (`<topic>_dlq`) under `pipeline.Construct`.
- Adding, splitting, or removing a pipeline stage in a single deployment breaks 24/7 operation: publishing to a new topic before all replicas subscribe causes unbounded latency or tenant-discovery gaps, splitting a stage without idempotency guards risks double-triggering external CI/VCS actions, and removing a stage before its primary, held, and DLQ queues drain strands in-flight requests forever.

---

## Scenario A: Publishing to a New Stage Before Consumers Converge

### Context in SubmitQueue

Suppose the orchestrator splits `validate` (`validate → runway merge-conflict-check`) by inserting a new intermediate stage `policy-check` (`validate → policy-check → runway merge-conflict-check`), adding `TopicKeyPolicyCheck` to `submitqueue/core/messagequeue` and a new row to `orchestrator.Stages`.

### What Goes Wrong in a Single-Step Rollout

1. **Canary / Rolling Deployment Stall:** Replica B (`v_new`, 1 of 20 pods) starts up. Its `validate` controller finishes validating PRs across 15 partitions it holds and publishes 200 messages to `topic = "policy-check"`. If Replica B crashes, scales down, or only holds `1/20`th of the consumer capacity while the other 19 pods are still on `v_old` (which has no `policy-check` consumer registered!), either zero pods consume `policy-check` during a rollback to `v_old`—stranding every one of those 200 requests permanently in `validating` with no timeout and no DLQ transition!
2. **Broker Topic Provisioning Skew (Vendor Override):** When a deployer overrides `platform/extension/messagequeue` with Kafka or SQS, `v_new`'s `validate` producer publishing to a physical topic that has not yet been provisioned across all brokers fails `Publish` on the critical path, burning `validate`'s retry budget and dead-lettering healthy user requests into `validate_dlq` (which terminates them as `error`!).

---

## Scenario B: Retiring or Merging a Stage While Deliveries Are In Flight or Held

### Context in SubmitQueue

Suppose the opposite refactor occurs: `dependency-analysis` is folded directly into `batch` (`batch → speculate` instead of `batch → dependency-analysis → speculate`), and a single release deletes the `TopicKeyDependencyAnalysis` entry from `orchestrator.Stages`.

### How In-Flight Work Gets Stranded Permanently

At the exact moment `v_new` rolls out across the orchestrator fleet:

1. **Unconsumed Primary Backlog:** `v_old`'s `batch` controller published 30 batch IDs to `topic = "dependency-analysis"` milliseconds before shutting down. Once `v_new` replaces all `v_old` pods, **nothing in the fleet subscribes to `"dependency-analysis"`**. Those 30 batches sit in `BatchStatePending` in `batch` and `queue_batch_state` forever—worse, because they remain in `queue_batch_state`, they can block downstream conflicting batches behind a phantom head that never advances!
2. **Postponed / Held Messages:** If any queue was frozen via `queuepause` (`FreezeProcessing: true`) during the deploy, messages parked on `"dependency-analysis"` via `delivery.Hold` wake up when the queue unfreezes to find zero subscribers.
3. **Unreconciled DLQ Backlog:** Messages that exhausted retries on `"dependency-analysis"` just before cutover sit in `"dependency-analysis_dlq"`. Removing the `Stage` row also removes `NewDLQDependencyAnalysisController`, so those batches never run terminal DLQ reconciliation and remain stuck in non-terminal public statuses on the Gateway forever!

---

## Resolution via the Three-Stage Protocol

### Adding or Splitting a Pipeline Stage (`validate → policy-check → runway`)

1. **Stage 1 (`R1` — Provision Topic & Register Consumer Only):**
   - Run `//tool/migrate --phase=expand` so broker-backed deployments provision `policy-check` and `policy-check_dlq` topics.
   - In `R1`, add `PolicyCheck` to `submitqueue/core/messagequeue` and register the `policy-check` row (plus its `DLQ` reconciler) in `orchestrator.Stages`, **while `validate` still publishes directly to `merge-conflict-check`**.
   - Ensure the upstream/downstream state transition is idempotent (e.g. `Request.State` check in both `validate` and `policy-check`) so retries or replays never trigger duplicate VCS checks.
2. **Stage 2 (`R2` — Cut Over Upstream Publisher):**
   - Confirm zero `R0` orchestrator replicas remain. Every live pod is now subscribed to `policy-check` and `policy-check_dlq`.
   - Deploy `R2`, switching `validate` to publish to `TopicKeyPolicyCheck`.
   - **Rollback safety:** If `R2` rolls back to `R1`, `R1` already runs the `policy-check` consumer and its DLQ reconciler, so every message `R2` published drains to completion without stranding a single request!
3. **Stage 3 (`R3` — Cleanup):** Remove any temporary transition flags once `R2` bakes.

### Retiring or Merging a Pipeline Stage (`dependency-analysis` → folded into `batch`)

1. **Stage 1 (`R1` — Stop Publishing, Keep Consuming):**
   - Update `batch` to perform dependency analysis inline and publish directly to `speculate`.
   - **Keep `TopicKeyDependencyAnalysis` (and its `DLQ` reconciler) registered in `orchestrator.Stages`** throughout `R1` (and `R2`).
2. **Stage 2 (Drain Verification Across All Shards & Tenants):**
   - Wait until zero `R0` replicas remain (so nothing can publish new messages to `dependency-analysis`).
   - Verify via queue admin/migration tooling across every shard and `MQ_TENANTS` entry that:
     - `queue_messages` vs `queue_offsets` lag on `dependency-analysis` is **0**,
     - `queue_delivery_state` holds **0** leased or postponed (`held`) rows on `dependency-analysis`, and
     - `dependency-analysis_dlq` lag is **0**.
3. **Stage 3 (`R3` — Unregister Stage & Contract Topic):**
   - Deploy `R3` removing the `dependency-analysis` row from `orchestrator.Stages` and retiring the proto message (`reserved` topic key / contract cleanup).
   - Run `//tool/migrate --phase=contract` to clean up `queue_offsets` / `queue_partition_leases` metadata or delete external broker topics.
