# Case Study 1: Full-Snapshot Optimistic Locking and Field Clobbering

[← Back to Deployment Design](index.md)

## Summary

- SubmitQueue's storage contract requires every `Update(ctx, entity, oldVersion, newVersion)` to replace **every non-primary-key field** under optimistic locking (`WHERE version = oldVersion`).
- During a mixed-version rollout (`R0` and `R1` replicas coexisting), an older `R0` replica that loads an entity, advances its state, and writes back its full snapshot does not know about fields introduced in `R1`.
- On SQL scalar columns, `R0`'s compiled `UPDATE` statement happens to omit the new column—leaving it stale rather than `NULL`—whereas on JSON-serialized columns (`speculation_path_set.paths`, `request_summary.metadata`, `request.change_uri`) and vendor key-value/document overrides (DynamoDB `PutItem`, Bigtable, Spanner), `R0` **actively deletes** data written by `R1`.
- Preventing silent data loss requires delaying business reliance on new mutable fields until `R0` replicas reach zero (Stage 2) and carrying unknown/new fields through `R1` snapshots before cutover.

---

## Scenario A: JSON Column Clobbering in `speculation_path_set`

### Context in SubmitQueue

The orchestrator persists a head batch's speculation tree in `speculation_path_set` (`PK: (queue, head)`), storing the slice of `entity.SpeculationPath` structs as a single JSON column `paths` (`submitqueue/orchestrator/extension/storage/mysql/speculation_path_set_store.go`):

```sql
UPDATE speculation_path_set SET paths = ?, version = ? WHERE queue = ? AND head = ? AND version = ?
```

Suppose a release adds a per-path field `BaseCommitSHA string` (`json:"base_commit_sha"`) to `entity.SpeculationPath` so `build` and `land` pin the exact base commit observed when `speculate` funded the path, instead of re-resolving the branch tip later.

### How Naive Single-Release Deployment Breaks

1. **Replica B (`v_new`)** processes a `speculate` delivery for `head = "42"`, populates `BaseCommitSHA = "abc1234"` on Path 1, writes `version = 2`, and publishes Path 1's build work to `build`.
2. Seconds later, a `buildsignal` or `cancel` delivery for another path under `head = "42"` lands on **Replica A (`v_old`)** because partition leases across `speculate` and `buildsignal` rebalanced during the rolling update.
3. **Replica A (`v_old`)** executes `SpeculationPathSetStore.Get(ctx, "42")`. Go's `json.Unmarshal(pathsJSON, &set.Paths)` decodes into `v_old`'s `entity.SpeculationPath` struct—which lacks `BaseCommitSHA`—silently discarding `"base_commit_sha": "abc1234"`.
4. **Replica A (`v_old`)** updates Path 2's status, increments `newVersion = 3`, and calls `Update`. Its `json.Marshal(set.Paths)` serializes Path 1 **without** `base_commit_sha`, overwriting the entire `paths` JSON blob at `version = 3`.
5. **Replica B (`v_new`)** later consumes `land` for Path 1, reloads `speculation_path_set` at `version = 3`, sees `BaseCommitSHA == ""`, and either fails with an invariant violation or merges against the wrong target commit!

```
Replica B (v_new)                     MySQL / KV Store                  Replica A (v_old)
─────────────────                     ────────────────                  ─────────────────
1. Populate Path[0].BaseCommitSHA
   Update(v1 -> v2) ───────────────▶ paths=[{sha:"abc1234"}], v=2
                                             │
                                             └────────────────────────▶ 2. Get("42") -> unmarshals
                                                                           into v_old struct (drops sha!)
                                                                        3. Mutate Path[1]
                                     paths=[{sha:""}], v=3 ◀───────────    Update(v2 -> v3) overwrites blob!
4. Reloads v=3 for land:
   BaseCommitSHA is GONE! 💥
```

---

## Scenario B: Vendor Key-Value Override Clobbering Scalar Fields

### Context in SubmitQueue

Even when a new field is modeled as a top-level field on `entity.Request` or `entity.Batch` (such as adding `Priority int32` to `entity.Request`), a deployer overriding `orchstorage.Storage` with a key-value or document store (e.g. DynamoDB `PutItem` with `ConditionExpression: version = :oldVersion`) implements `Update` literally according to `submitqueue/extension/storage/README.md`:

> **Updates replace every non-primary-key field.**

Unlike MySQL—where `v_old`'s hardcoded SQL string `UPDATE request SET change_uri = ?, land_strategy = ?, state = ?, version = ?` does not mention the newly appended `priority` column—a `v_old` DynamoDB `PutItem` marshals only `v_old`'s item attributes and **erases** the `priority` attribute from the item whenever `v_old` transitions `request.State` from `validating` to `validated` or `batched`!

Even on MySQL, if `R1` mutates an existing column *correlated* with the new column (for example, changing `state` while updating `state_reason`), `v_old` advancing `state` leaves the old `state_reason` column frozen at a value that contradicts the new `state`.

---

## Resolution via the Three-Stage Protocol

1. **Stage 1 (`R1` — Expand Structs & Storage, Keep Readers Tolerant):**
   - Apply `ADD COLUMN` (for SQL) on all shards first.
   - Deploy `R1`, which adds `BaseCommitSHA` (or `Priority`) to the Go entity, SQL `SELECT`/`INSERT`/`UPDATE` column lists, and KV item mappers, and populates it when creating paths/requests—**while downstream readers (`build`, `land`) still fall back cleanly when the field is empty** (because `R0` replicas can still create rows without it or overwrite JSON/KV blobs while `R0` is draining).
2. **Stage 2 (`R2` — Wait for Zero `R0` Replicas, Backfill Active State, Switch Readers):**
   - Wait until `submitqueue_build_info` and `queue_subscriber_heartbeats` confirm **zero `R0` replicas** remain. Once `R0` is gone, every replica in the fleet preserves `BaseCommitSHA` / `Priority` across every `Get` → `Update` cycle.
   - Backfill any non-terminal rows created or touched during the `R0`+`R1` overlap window using CAS (`WHERE version = oldVersion`), or wait for bounded in-flight `speculation_path_set` rows created under `R0` to conclude.
   - Deploy `R2`, enabling strict reader logic that relies on `BaseCommitSHA` / `Priority`.
3. **Stage 3 (`R3` — Retire Legacy Fallback):**
   - After `R2` bakes across the fleet, remove the fallback path in `R3`.

### Design Rule Derived

Never ship a single release that both **writes a new field on a mutable versioned entity** and **requires that field to remain non-empty after subsequent pipeline hops**. Until 100% of replicas carry the field in their entity struct and persistence mapper, any optimistic-locking `Update` by an older replica can strip it from JSON columns or whole-item KV stores.
