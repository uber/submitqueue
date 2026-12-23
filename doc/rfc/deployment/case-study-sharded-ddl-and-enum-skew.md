# Case Study 2: Sharded DDL Skew, Missing Defaults, and State-Bucket Splitting

[← Back to Deployment Design](index.md)

## Summary

- Sharded databases (such as Vitess or horizontally partitioned MySQL) apply DDL asynchronously across shards; at any midpoint of a schema rollout, Shard A has the new table/column while Shard B is still on the prior schema.
- Deploying code that references a new SQL column *before* every shard finishes `PhaseExpand` causes `Error 1054: Unknown column` on lagging shards; conversely, adding a `NOT NULL` column *without* a `DEFAULT` breaks `R0` `INSERT` statements on upgraded shards.
- Adding a new lifecycle state value to `queue_batch_state` (`PK: (queue, state, batch_id)`) in a single release breaks `R0` orchestrator replicas that enumerate active state buckets by a compiled list of known states, causing them to miss in-flight batches during conflict analysis and speculation!

---

## Scenario A: Sharded DDL Skew and `NOT NULL` Without `DEFAULT`

### Context in SubmitQueue

Every SubmitQueue and Stovepipe table leads its primary key with `queue` (or `tenant` for `queue_*` tables), enforced by `//tool/linter/queueshard`, so queues distribute across database shards (`Shard 1` owning queues `a..m`, `Shard 2` owning `n..z`).

Suppose an engineer adds a required column `submitted_by VARCHAR(255) NOT NULL` (with **no `DEFAULT`**) to `request` (`submitqueue/orchestrator/extension/storage/mysql/schema/request.sql`) and updates `requestStore.Create` and `requestStore.Get` in the same PR:

```sql
-- Naive breaking DDL: no DEFAULT!
ALTER TABLE request ADD COLUMN submitted_by VARCHAR(255) NOT NULL;
```

### Two Failure Paths — Both Fatal

1. **If DDL runs before code deploys:**
   - `Shard 1` completes `ALTER TABLE` first.
   - All running `R0` orchestrator pods are still executing `INSERT INTO request (id, queue, change_uri, land_strategy, state, version) VALUES (?, ?, ?, ?, ?, ?)`.
   - Under strict SQL mode (`STRICT_TRANS_TABLES`, standard in MySQL 8 / Vitess), every `start` delivery for queues on `Shard 1` immediately fails with `Error 1364 (HY000): Field 'submitted_by' doesn't have a default value`!
2. **If code deploys before DDL finishes on all shards:**
   - Even if `DEFAULT ''` were added, suppose `R1` deploys while `Shard 1` has `submitted_by` and `Shard 2` is still running online DDL (`gh-ost` / `vreplication` cutover pending).
   - `R1` executes `SELECT id, queue, change_uri, land_strategy, state, version, submitted_by FROM request ...` against `Shard 2`, immediately failing every `Get`, `Create`, and `Update` on `Shard 2` with `Error 1054 (42S22): Unknown column 'submitted_by' in 'field list'`.
3. **If `AFTER <col>` is used instead of appending:**
   - If an operator manually runs `ADD COLUMN submitted_by ... AFTER change_uri` while `request.sql` places it at the end, fresh shards and upgraded shards diverge in physical column order—breaking row-based replication consumers, `SELECT *` admin tooling, and schema drift checks ([AGENTS.md](../../../AGENTS.md#sql-schema-changes)).

---

## Scenario B: Introducing a New `BatchState` Bucket in `queue_batch_state`

### Context in SubmitQueue

To stay within the key-value storage contract without secondary indexes, `batch` has no index on `state`. Instead, `queue_batch_state` (`PK: (queue, state, batch_id)`) maintains advisory membership buckets per state, and `submitqueue/orchestrator/core/batch` queries each active state bucket by exact `(queue, state)` prefix to discover in-flight batches for dependency analysis and speculation ([Orchestrator Schema README](../../../submitqueue/orchestrator/extension/storage/mysql/schema/README.md#queue_batch_state-table)).

### How Single-Stage State Introduction Causes Trunk Corruption

Suppose a feature splits `BatchStateBuilding` into `BatchStatePreparing` and `BatchStateBuilding`:

1. **Replica B (`v_new`)** creates Batch 10, transitions it into `BatchStatePreparing`, inserts `(queue="main", state="preparing", batch_id="10")` into `queue_batch_state`, and deletes its prior bucket entry.
2. **Replica A (`v_old`)** receives the next `dependency-analysis` delivery for Batch 11 on `"main"`. To find all active ahead batches that Batch 11 could conflict with, **Replica A (`v_old`)** queries `queue_batch_state` for its compiled list of active states (`pending`, `speculating`, `building`, `landing`).
3. Because **Replica A (`v_old`)** never queries `state = "preparing"`, **Batch 10 is completely invisible to Replica A**!
4. Replica A concludes Batch 11 conflicts with nothing ahead of it, speculates Batch 11 directly against current `HEAD` (skipping Batch 10), and can land Batch 11 out of order or break trunk semantics!
5. Conversely, if **Replica A (`v_old`)** loads Batch 10 directly by ID (`BatchStore.Get(ctx, "10")`), `batch.State` is `"preparing"`, which `v_old`'s `switch batch.State` treats as an unrecognized state—returning a non-retryable invariant error that sends the delivery to DLQ and terminates Batch 10 as failed!

---

## Resolution via the Three-Stage Protocol

### Fixing Sharded DDL Skew (`submitted_by`)

1. **Stage 1a (Expand DDL on 100% of Shards First):**
   - Append `submitted_by VARCHAR(255) NOT NULL DEFAULT ''` at the end of `request` (mirroring `request_log.sql`'s `event VARCHAR(64) NOT NULL DEFAULT ''`).
   - Run `//tool/migrate --phase=expand` across **every** shard and verify `schema_ledger` shows `applied` on 100% of shards before starting any binary rollout. `R0` `INSERT`s succeed on every shard throughout DDL rollout because `DEFAULT ''` satisfies `NOT NULL`.
2. **Stage 1b (`R1` Binary Rollout):**
   - Deploy `R1`, which populates `submitted_by` on new writes and reads it back, treating `""` as "recorded before `R1`".
3. **Stage 2 / 3 (Backfill & Optional Constraint Tightening):**
   - Backfill historical rows if needed; never drop `DEFAULT ''` until zero code paths can omit the column (and in practice, keeping `DEFAULT ''` permanently in SQL costs nothing and prevents future rollback hazards).

### Fixing `BatchState` Bucket Evolution (`BatchStatePreparing`)

1. **Stage 1 (`R1` — Teach Readers & Bucket Enumerators First):**
   - Define `BatchStatePreparing` in `entity`, add `"preparing"` to the active-bucket enumeration list in `core/batch`, and teach every controller `switch` statement (`speculate`, `cancel`, `dependencyanalysis`, `conclude`, `dlq`) how to handle a batch in `BatchStatePreparing`—**without any controller transitioning batches into `BatchStatePreparing` yet**.
2. **Stage 2 (`R2` — Enable Transitions Once Zero `R0` Replicas Remain):**
   - After 100% of orchestrator replicas run `R1`, deploy `R2` enabling the transition into `BatchStatePreparing`. Every replica in the fleet now includes `"preparing"` in `queue_batch_state` prefix scans and handles it in state switches.
   - If `R2` must be rolled back, rolling back to `R1` is completely safe because `R1` already understands `BatchStatePreparing` rows left in the database!
