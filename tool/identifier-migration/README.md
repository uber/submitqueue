# Migrate domain queue names and SubmitQueue IDs in MySQL

Use this maintenance-window procedure to upgrade existing MySQL 8 InnoDB schemas. Fresh databases use the checked-in schemas directly. The new contract is 1–64 ASCII characters from `[a-z0-9_-]` for a domain queue name, and 1–32 characters from that alphabet for an opaque SubmitQueue request or batch ID. No queue, request, or batch identifier is renamed. Stovepipe request IDs and generic message-queue tenants, topics, and partition keys are out of scope. A service may use its domain queue names as message-queue tenants; in that case, its configured tenant values must meet the queue-name contract.

## Before the window

Before auditing the `stovepipe` scope on older shards, install [`issue_log_by_acceptance`](../../stovepipe/extension/storage/mysql/schema/issue_log_by_acceptance.sql) and [`project_log_by_acceptance`](../../stovepipe/extension/storage/mysql/schema/project_log_by_acceptance.sql) and complete the existing Stovepipe ordered-history rollout. The audit fails if either table is missing; the identifier migration does not create, populate, or backfill these tables.

1. Inventory every database shard and its logical schema scopes (`gateway`, `orchestrator`, `tango`, `stovepipe`, `counter`). For a database used by more than one scope, run each applicable scope. Validate queue names wherever configured: gateway queue lists and pause files, orchestrator profiles, merge overrides, Stovepipe overrides, queue-bound tenant lists, and Stovepipe web host configuration. Check clients, queued work, and extension state outside these MySQL tables as well.
2. Use a read-only MySQL account to audit each database and scope. This can flag problems in advance while services are active, but is not cutover proof. Repeat under the writer fence. The tool checks byte length and alphabet on existing values and tests unique keys with target string comparisons. The preflight scans can be expensive; establish timing and free disk on a restored copy before scheduling production work.
3. If any audit fails, stop. Examples include existing names like `repo/main` or `repo?test=slow`, uppercase, spaces, overlong values, and byte-distinct legacy keys that would collapse under the target comparison. Neither the tool nor this procedure authorizes renames, truncation, substitutions, dropped rows, or normalization. Keep the legacy schema and arrange a separate reviewed remediation with affected clients and systems before retrying.

Pass the database connection through `IDENTIFIER_MIGRATION_MYSQL_DSN` (including the schema name; use your secret injection mechanism). `-database` must independently name that same schema. Do not include secrets in flags, logs, or shell history.

```sh
./tool/bazel run //tool/identifier-migration -- -scope gateway -database submitqueue -mode audit
```

## Cutover

1. Stop admissions and scheduled producers, then allow in-flight/DLQ work for the affected queues to drain or verify that any intentionally retained messages and replayable payloads meet the contract byte for byte. Fence or stop publishers, consumers, write-capable maintenance jobs, and operator writes to all affected stores. Keep writers stopped across all scopes on every affected shard until verification and the service rollout are complete. Arrange a read outage too: MySQL DDL may block readers while rebuilding tables. `-maintenance-window` is an operator acknowledgment, not a distributed lock.
2. Take a consistent backup or snapshot of all affected storage and queue state and verify the restore point before changing any table. Keep the backup, exact pre-change table definitions and binary versions, and the scope/database inventory. Rerun `audit` for every scope with writers fenced. For `apply`, use a narrowly authorized account with SELECT and ALTER access to the intended schema. Run only one migration process per database at a time.
3. Run `apply` for each audited scope. It repeats the preflight for all tables in the selected scope before the first ALTER, uses strict SQL mode, and changes only named columns with `MODIFY COLUMN`. It neither reorders columns nor recreates any index. Stovepipe queue columns and Stovepipe request-ID columns are separate changes and can be migrated in either order; never run these ALTERs concurrently on the same tables.

```sh
./tool/bazel run //tool/identifier-migration -- -scope gateway -database submitqueue -mode apply -maintenance-window
./tool/bazel run //tool/identifier-migration -- -scope gateway -database submitqueue -mode verify
```

4. Verify every scope. Compare row counts, sample archived IDs byte-for-byte across requests, batch links and projections, and run a representative retained change-history lookup with `EXPLAIN`. The change URI mapping uses the existing `(queue, change_uri, received_at_ms, request_id)` index and bounded reverse scan. Smoke test using the new binaries while writes are fenced, then enable compatible producers and workers. Confirm that a retained work item can be replayed with the same ID and queue, that duplicate protection still applies, and that receipt-ordered history is complete. Preserve the migration output and backup until the rollout is accepted.

## Failure and rollback

MySQL commits DDL per table. A failure may leave a mix of legacy and new tables; do not resume writers or deploy traffic on that mix. Check the tool output and actual table definitions. If a connection was lost, inspect and wait for any still-running ALTER before retrying. Once the underlying issue is resolved, `apply` re-audits and skips already-canonical columns, so it can finish a partial migration or safely repeat a completed one.

If the window must be abandoned before writers resume, restore the consistent pre-change backup and confirm the affected storage and queue positions match the stopped writers. Restart the previous binaries/config only after verifying legacy definitions and retained data. Do not widen or rename data as an improvised rollback. After writers resume, especially once nondecimal IDs are admitted by newly deployed clients or extensions, old gateway binaries may reject those IDs. A rollback then needs a separately reviewed roll-forward or replay/recovery plan; blindly restoring the backup would lose accepted writes.
