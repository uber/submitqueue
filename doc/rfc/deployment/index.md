# Zero-Downtime Deployment and Schema/API Evolution

**Proposed design.** Component version stamping, `schema_ledger`, `compatibility.yaml`, and `//tool/migrate` describe proposed mechanisms not yet implemented on `main`.

SubmitQueue operates continuously as a 24/7 submission pipeline across repositories where halting merges or dropping accepted requests is unacceptable. Deployers embed SubmitQueue's domain libraries into their own service hosts, scale replicas independently, shard persistence and messaging by queue or tenant, and frequently override built-in MySQL extensions with custom key-value, document, or broker backends. This proposal defines how SubmitQueue versions its code, schemas, and wire contracts, tracks deployed versions across sharded infrastructure, and executes breaking storage and API changes without downtime.

## Core Principles

- **Zero-downtime 24/7 operation is mandatory:** Every code, schema, queue, and RPC change must roll out while traffic is live, builds are polling, and merges are in flight, without requiring maintenance windows or global queue pauses.
- **Mixed-version coexistence (`N` and `N-1`) is the steady state of every rollout:** Replicas of `gateway`, `orchestrator`, `runway`, `stovepipe`, and `web` upgrade asynchronously; two adjacent release versions may read and write the same shard, lease the same queue partitions in turn, and serve alternating requests behind a load balancer.
- **Breaking changes execute in three stages (Expand → Migrate → Contract):** Destructive or incompatible changes never ship in a single release; Stage 1 expands schemas/contracts additively and dual-writes while reading legacy fields, Stage 2 backfills historical state and switches readers/producers to the new representation, and Stage 3 removes legacy writes and drops retired fields.
- **Every stage preserves instant binary rollback:** Binary rollback to the immediately preceding checkpoint release must succeed without schema rollback or data loss; destructive DDL (`DROP COLUMN`, `DROP TABLE`) runs only after the release that stopped referencing legacy columns has baked across 100% of replicas.
- **Storage is sharded and upgrades non-atomically:** Every table leads its primary key with the shard key (`queue` or `tenant`), cross-shard transactions do not exist, and schema changes apply shard by shard; expand DDL must finish on all shards before code referencing new columns deploys, and contract DDL must wait until no replica references retired columns.
- **Version coordinates separate code identity from contract compatibility:** Every binary stamps an exact immutable `CodeVersion` alongside per-seam `SchemaVersion` and wire-contract epochs so preflight tooling can prove compatibility before a rollout starts.
- **Consumers upgrade before producers on every wire boundary:** New RPC fields, continuation-token versions, queue topics, and enum values must be accepted by 100% of receiving replicas before any producer emits them.
- **Migration tooling is contract-driven and vendor-extensible:** Built-in tooling derives and validates SQL migrations from declarative table schemas for the reference MySQL backends while exposing a backend-neutral `migration.Driver` and plan-export surface so deployers overriding storage or queues can enforce the same stage gates on custom infrastructure.

---

## 1. Deployment Topology and Coexistence Model

- SubmitQueue is deployed as independent host binaries (`gateway`, `orchestrator`, `runway`, `stovepipe`, `web`) that import repository library packages at a pinned module version and wire deployment-specific extensions.
- Within a single service, rolling updates, canary pools, and autoscaling mean `v_old` and `v_new` replicas concurrently process requests for the same business queue.
- Partition leases move dynamically across replicas on restart or rebalance, so a single request or batch routinely crosses multiple binary versions before reaching a terminal state.
- Storage and queue backends may be horizontally sharded by `queue` or `tenant`, routed per queue to distinct backend technologies via `Factory.For`, or replaced entirely by vendor implementations.

### Independent Failure and Rollout Boundaries

A production deployment spans five runtime process types and four asynchronous or synchronous boundaries:

```
                         ┌──────────────────────┐
   CLI / SDK Callers ───▶│  Gateway Replicas    │◀─── Web UI Host Replicas
     (v_cli_a..z)        │   (v_gw_1, v_gw_2)   │      (v_web_1, v_web_2)
                         └────┬────────────▲────┘
                              │ start /    │ log /
                              │ cancel     │ hook
                              ▼            │
                         ┌────┴────────────┴────┐
                         │ Orchestrator Replicas│
                         │ (v_orch_1, v_orch_2) │
                         └────┬────────────▲────┘
       merge-conflict-check / │            │ merge-conflict-check-signal /
                 runway-merge │            │ merge-signal
                              ▼            │
                         ┌────┴────────────┴────┐
                         │   Runway Replicas    │
                         │  (v_rw_1, v_rw_2)    │
                         └──────────────────────┘

   Shared / Sharded State:
   ┌─────────────────────────┐  ┌─────────────────────────┐  ┌─────────────────────────┐
   │ Gateway Storage Shards  │  │ Orchestrator Storage    │  │ Message Queue Shards    │
   │  PK: (queue, ...)       │  │  Shards PK: (queue, ...)│  │  PK: (tenant, ...)      │
   └─────────────────────────┘  └─────────────────────────┘  └─────────────────────────┘
```

In a client deployment (an external monorepo importing `github.com/uber/submitqueue`), the deployer owns each host's `main.go`, extension implementations, transport wiring, and rollout orchestrator. Consequently, the design cannot assume simultaneous cutover across services, atomic database DDL across shards, or homogeneous replica fleets.

### Intra-Service Partition Lease Handoffs

Even inside a single service, in-flight entities are not pinned to the replica version that created them:

1. **Lease rebalancing:** All thirteen orchestrator pipeline stages share consumer group `orchestrator` ([Orchestrator Workflow](../submitqueue/workflow.md)). When a rolling deployment terminates a `v1` pod, its `(tenant, consumer_group, topic, partition_key)` leases expire or release and are claimed by a `v2` pod—or vice versa during a canary or rollback.
2. **Held deliveries:** Stages such as `buildsignal` and consumer-gate pauses call `delivery.Hold(delayMs)` ([Consumer Hold](../consumer-hold.md)), returning the message to the queue invisible until the hold expires. The replica that receives the redelivered message minutes later may run an older or newer binary than the replica that parked it.
3. **Optimistic-lock retries:** Two controllers (for example `cancel` on `v1` and `speculate` on `v2`) can load the same `Batch` or `Request` concurrently; the loser receives `storage.ErrVersionMismatch`, reloads the winner's snapshot, and writes back a complete replacement row ([Storage Optimistic Locking](../../../submitqueue/extension/storage/README.md#optimistic-locking-contract)).

---

## 2. Component Versioning and Compatibility Coordinates

- Every commit on `main` already receives an immutable Go pseudo-version (`v0.3.0-yyyymmddhhmmss-<sha12>`); deployable releases additionally declare structured compatibility epochs for each storage and wire seam they touch.
- A single global version number is too coarse because `gateway`, `orchestrator`, `runway`, and `stovepipe` own disjoint schemas and wire surfaces ([Service-Scoped Extensions](../service-scoped-extensions.md)).
- Each binary embeds a static `BuildDescriptor` recording its exact `CodeVersion` plus `[MinCompatible, Current]` version intervals for every storage seam and API contract compiled into that host.
- Releases that complete Stage 1 (dual-write) or Stage 2 (read-cutover) of a breaking change are tagged as **Checkpoint Releases**, forming the mandatory stepping stones when upgrading across multiple breaking changes.

### Four-Layer Versioning Model

| Layer | Identifier Format | Scope | Authority |
|---|---|---|---|
| **1. Code Version** | Go pseudo-version `v0.3.0-YYYYMMDDHHMMSS-abcdef123456` or SemVer tag `vX.Y.Z` | Exact source revision compiled into a host binary (plus host VCS commit when wrapped by an external repo) | Git tag (`tag-go-pseudoversion.yml`) stamped at Bazel link time |
| **2. Storage Seam Epoch** | Monotonic integer `S` (e.g. `14`) with binary support window `[MinSchema, MaxSchema]` | Per-schema aggregate: `submitqueue.gateway.storage`, `submitqueue.orchestrator.storage`, `submitqueue.tango`, `platform.counter`, `platform.messagequeue`, `stovepipe.storage` | `schema/version.go` co-located with each seam's contract/backend |
| **3. Queue Wire Epoch** | Proto package major + monotonic message revision `Q` with `[MinProducer, Current]` | Per queue contract package: `submitqueue.core.messagequeue`, `api.runway.messagequeue`, `api.base.hook`, `stovepipe.core.messagequeue` | Contract descriptor options in each `messagequeue` package |
| **4. RPC & Token Epoch** | Proto service package (`uber.submitqueue.gateway`) + explicit token version integers (e.g. `listPageTokenVersion = 1`) | External gRPC/Connect surfaces and opaque continuation tokens echoed by clients | `api/{domain}/.../proto` and controller cursor codecs |

### Why Per-Seam Epochs Are Necessary

A deployment that runs `gateway` and `orchestrator` on separate database clusters ([Service-Scoped Extensions](../service-scoped-extensions.md)), or replaces `platform.messagequeue` with Kafka while keeping MySQL for `submitqueue.orchestrator.storage`, only migrates the seams it actually deploys. Tracking one monotonic integer per seam avoids false coupling between unrelated subsystems while giving operators an exact compatibility check:

- A binary `B` with storage window `[MinSchema: 12, MaxSchema: 13]` may start against any shard whose applied schema version `V` satisfies `12 <= V <= 13`.
- Two binaries `B_old` and `B_new` can coexist safely over a shared shard if and only if their schema windows overlap (`max(B_old.Min, B_new.Min) <= V <= min(B_old.Max, B_new.Max)`) and their wire-contract read windows cover each other's emitted versions.

### Build Stamping via Bazel

Every server and CLI binary links a small `platform/version` package populated through Bazel `x_defs` workspace status variables (`STABLE_SQ_CODE_VERSION`, `STABLE_SQ_GIT_COMMIT`, `STABLE_HOST_CODE_VERSION`, `STABLE_BUILD_TIMESTAMP`). External deployers building in their own monorepo stamp both the upstream `submitqueue` module version from `go.mod` / `MODULE.bazel` and their own host revision, ensuring `CodeVersion` uniquely identifies both the library logic and the host profile wiring.

---

## 3. Version Tracking and Fleet Observability

- Running replicas self-report their stamped `CodeVersion`, host version, and supported seam windows via structured startup logs, a constant-one telemetry gauge, and health/introspection metadata.
- Persistent storage tracks applied and in-progress schema epochs per physical shard—never in a single unsharded global table—so partial shard rollouts are visible and enforceable.
- A repository-level compatibility manifest (`compatibility.yaml`) records checkpoint releases and cross-service bounds so deploy automation can compute valid upgrade paths offline before touching production.

### Runtime Fleet Tracking

To know with certainty whether `v_old` replicas have drained before advancing from Stage 1 to Stage 2 or Stage 3, version visibility is built into three existing observability channels:

1. **Telemetry Gauge (`submitqueue_build_info`):** At process startup, each host emits a gauge with value `1` tagged with `service`, `code_version`, `host_version`, and per-seam target versions. Rollout controllers verify `sum(submitqueue_build_info{code_version!=target}) == 0` over a full scrape and lease-expiration window before unlocking the next migration phase.
2. **Queue Subscriber Heartbeats (`queue_subscriber_heartbeats`):** In the SQL message queue backend, active consumers already heartbeat `(tenant, consumer_group, topic, subscriber_name)` ([Per-Tenant Sharding](../messagequeue-tenant-sharding.md)). Recording `code_version` on the heartbeat row (an additive column on `queue_subscriber_heartbeats`) lets preflight tooling query active consumer versions directly from the queue shards without relying solely on external metrics pipelines.
3. **RPC Introspection (`PingResponse`):** Extending `PingResponse` additively across `gateway`, `orchestrator`, `runway`, and `stovepipe` with optional `code_version` and `host_version` fields allows CLI tools, smoke tests, and load-balancer canaries to inspect the exact version answering an endpoint.

### Per-Shard Storage Version Ledger

In a sharded database (such as Vitess routing by `queue` or `tenant`), schema DDL is applied shard by shard or keyspace-range by keyspace-range. A global version table on an unsharded database would lie whenever Shard 03 failed mid-DDL while Shards 01–02 succeeded, and any table without a leading shard key violates `//tool/linter/queueshard`.

Each SQL storage database instead includes a shard-routed ledger table whose primary key leads with the schema's shard column (`queue` for domain storage, `tenant` for the message queue) using a reserved sentinel shard probe per physical shard or routing directly to each underlying shard connection during DDL administration:

```sql
CREATE TABLE IF NOT EXISTS schema_ledger (
    queue VARCHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    seam VARCHAR(128) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    version INT NOT NULL,
    phase VARCHAR(32) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    state VARCHAR(32) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    applied_by_version VARCHAR(128) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    updated_at_ms BIGINT NOT NULL,
    PRIMARY KEY (queue, seam, version)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;
```

- **Zero hot-path overhead:** Controllers never query `schema_ledger` per request. Only the migration tool writes to it (transitioning `state` from `applying` → `applied`) and optional host startup checks verify shard readiness.
- **Vendor-backend equivalent:** Deployers overriding storage with DynamoDB, Bigtable, or Spanner store the identical `(seam, version, phase, state, applied_by_version, updated_at_ms)` tuple in their backend's control-plane metadata item or infrastructure state store through the `migration.Driver` interface (Chapter 5).

### Checked-In Compatibility Manifest

Each repository revision maintains a machine-readable `compatibility.yaml` (validated in CI against `schema/` and `api/` changes) declaring current seam epochs and minimum compatible peer versions:

```yaml
code_version: v0.4.0
checkpoint: true
previous_checkpoint: v0.3.0
seams:
  submitqueue.gateway.storage:
    current: 5
    min_compatible: 4
  submitqueue.orchestrator.storage:
    current: 8
    min_compatible: 7
  platform.messagequeue:
    current: 3
    min_compatible: 3
contracts:
  api.runway.messagequeue:
    emits: 2
    accepts_min: 1
  api.submitqueue.gateway:
    list_page_token_emits: 1
    list_page_token_accepts_min: 1
peers:
  runway_min_version: v0.3.0
  gateway_min_version: v0.3.0
```

---

## 4. Three-Stage Breaking Change Protocol (Expand → Migrate → Contract)

- Every breaking change to storage schemas, serialized JSON blobs, queue contracts, or RPC surfaces is decomposed into three sequential stages separated by fleet convergence gates.
- **Stage 1 (Expand)** adds the new storage or wire structure, deploys consumers/readers that understand both formats, and dual-writes new and legacy representations while keeping legacy reads authoritative for rollback safety.
- **Stage 2 (Migrate)** backfills historical rows idempotently under optimistic locking, drains pre-expansion queue messages, and switches readers and producers to the new representation while preserving legacy dual-writes.
- **Stage 3 (Contract)** deploys code that stops reading and writing the legacy representation, then executes destructive schema cleanup or marks retired proto fields `reserved`.

### Overview Across Boundaries

| Stage | Storage (SQL & KV/JSON) | Queue Endpoints (`protojson`) | RPC Endpoints & Cursors | Safe Binary Rollback Target |
|---|---|---|---|---|
| **Stage 1: Expand** | 1a. Apply additive DDL (`ADD COLUMN ... DEFAULT`, `CREATE TABLE`) on all shards.<br>1b. Deploy `R1`: dual-write `old + new` (and preserve `new` on read-modify-write); read `old` (fallback `new`). | Deploy `R1` consumers accepting both `old` and `new` fields/enums/topics. Producers keep emitting `old` (or emit `old + new` for additive fields). | Deploy `R1` servers implementing new RPCs, accepting `old` + `new` request shapes and decoding cursor versions `{v1, v2}` while still minting `v1`. | **Rollback to `R0`** at any instant: `old` columns, payloads, and cursors are 100% populated and valid. |
| **Stage 2: Migrate** | 2a. Confirm zero `R0` replicas.<br>2b. Run online per-shard backfill (`old → new`) using CAS (`version = oldVersion`).<br>2c. Deploy `R2`: read `new` exclusively; keep dual-writing `old + new`. | Confirm zero `R0` consumers across all `MQ_TENANTS`. Deploy `R2` producers emitting `new` format/topic. Drain in-flight messages on legacy topics. | Deploy `R2` clients calling new RPCs/fields, and `R2` servers minting cursor `v2` (while still decoding `{v1, v2}`). | **Rollback to `R1`** at any instant: `R2` maintained `old` dual-writes, and `R1` already understands `new` wire/cursor shapes. |
| **Stage 3: Contract** | 3a. Confirm zero `R1` replicas + bake window.<br>3b. Deploy `R3`: stop reading/writing `old` columns in all queries.<br>3c. Confirm zero `R2` replicas.<br>3d. Run `DROP COLUMN` / `DROP TABLE` on all shards. | Confirm zero lag on legacy topics across all shards. Deploy `R3` removing legacy topic subscriptions and fallback decoders; mark proto tags/names `reserved`. | After max cursor TTL / client upgrade window, deploy `R3` removing `v1` cursor decoder and legacy RPC handlers; mark retired proto fields `reserved`. | **Forward from `R2` (`R3 → R2` before step 3d)**: once 3d drops columns, `R3` is the new floor. |

```mermaid
sequenceDiagram
    autonumber
    participant DB as Sharded Storage / MQ
    participant Fleet as Service Replicas (Rolling)
    participant Backfill as Migration / Backfill Job

    Note over DB,Backfill: Baseline: 100% Fleet at R0, Schema at S0
    DB->>DB: Stage 1a: Expand DDL on all shards (S0 -> S1, additive + DEFAULT)
    Fleet->>Fleet: Stage 1b: Roll out R1 (R0 + R1 coexist; R1 dual-writes old+new, reads old)
    Note right of Fleet: Gate 1: Verify 0 replicas on R0
    Backfill->>DB: Stage 2a: Per-shard CAS backfill (populate new for pre-R1 rows)
    Fleet->>Fleet: Stage 2b: Roll out R2 (R1 + R2 coexist; R2 reads new, still dual-writes old+new)
    Note right of Fleet: Gate 2: Verify 0 replicas on R1 + bake period
    Fleet->>Fleet: Stage 3a: Roll out R3 (R2 + R3 coexist; R3 drops all SQL/code refs to old)
    Note right of Fleet: Gate 3: Verify 0 replicas on R2
    DB->>DB: Stage 3b: Contract DDL on all shards (S1 -> S2, DROP old column/table)
```

### Boundary-Specific Rules

#### A. Storage Schema and Optimistic-Locking Rules

1. **Append-only column order with explicit defaults:** Following the repository SQL contract ([AGENTS.md](../../../AGENTS.md#sql-schema-changes)), every `ADD COLUMN` appends after existing columns without `FIRST` or `AFTER` and carries either `NULL` or an explicit `NOT NULL DEFAULT <sentinel>` so `R0` replicas—whose compiled `INSERT` statements omit the new column—continue inserting rows cleanly while `R1` rolls out (see [Case Study 2](case-study-sharded-ddl-and-enum-skew.md)).
2. **Full-row replacement preservation in `R1`:** SubmitQueue's `Update` contract replaces every non-primary-key field under `WHERE version = ?` ([Storage README](../../../submitqueue/extension/storage/README.md#optimistic-locking-contract)). In `R1`, entities MUST load, carry in memory, and write back the newly added field even before controllers switch business logic to read it, and JSON/KV stores must preserve unknown or newly added attributes so an `R0`/`R1` interleaving cannot clobber data written by a newer replica (see [Case Study 1](case-study-storage-snapshot-clobber.md)).
3. **CAS-safe online backfill:** Mutable entities (`request`, `batch`, `request_summary`, `speculation_path_set`) must never be backfilled by blind `UPDATE table SET new_col = ...` statements that bypass `version`, or a concurrent controller's in-flight `Update` will overwrite the backfill—or vice versa. Backfill workers scan `(queue, id)` ranges in small pages, compute `new_col` from `old_col`, and execute `UPDATE ... SET new_col = ?, version = version + 1 WHERE queue = ? AND id = ? AND version = ?`. If a live controller races the backfill, `ErrVersionMismatch` triggers a harmless retry on either side. Immutable tables (`request_log`, `request_receipt`, `change_uri_request_mapping`) contain no `version` column and can be backfilled idempotently with `INSERT IGNORE` (for new mapping tables) or conditional `UPDATE ... WHERE new_col = <sentinel>`.
4. **Mapping and index migrations:** Because secondary indexes that span shards or violate the KV contract are forbidden ([Storage Key-Value Contract](../../../submitqueue/extension/storage/README.md#key-value-contract)), adding a new access path means creating a new queue-leading mapping table (e.g. `change_uri_request_mapping`), dual-writing to it in `R1`, backfilling from the authoritative store in Stage 2, switching `R2` readers to the mapping table, and retiring the old table in Stage 3 ([Gateway Schema Legacy Retirement](../../../submitqueue/gateway/extension/storage/mysql/schema/README.md#legacy-table-retirement)).

#### B. Message Queue Wire Rules

1. **Additive evolution via `protojson`:** Queue contracts serialize with `UseProtoNames: true` and deserialize with `DiscardUnknown: true` ([Message Queue Contract](../messagequeue-contract.md)). Adding an optional field is safe once consumers that depend on it have rolled out; older replicas silently ignore unknown JSON keys during Stage 1.
2. **Enum vs. open-string discipline:** In `protojson`, sending a newly added proto enum name (such as a new `FailureKind` in `api/runway/messagequeue`) to an older consumer fails unmarshaling unless `DiscardUnknown` is enabled—and with `DiscardUnknown: true`, `protojson` silently maps an unrecognized enum string to `0` (`UNSPECIFIED`)! Any new enum value that changes control flow (e.g. a new `Outcome` or `MergeStrategy`) MUST therefore be taught to all consumers in `R1` before any producer emits it in `R2`. High-churn lifecycle vocabularies across services should keep using open `string` fields (as `Log.status` and `Log.event` do) with graceful unknown-status fallbacks (see [Case Study 3](case-study-queue-contract-skew.md)).
3. **Cross-service vs. intra-service payloads:** Intra-service topics (`validate`, `batch`, `speculate`, `build`, `conclude`) carry only entity IDs, shifting compatibility onto the storage schema. Cross-service topics (`start`, `log`, `submitqueue-hook`, `merge-conflict-check`, `runway-merge`, `merge-signal`) carry full payloads: changing a field's type or meaning requires adding a parallel field in `.proto`, populating both in `R1`/`R2`, and retiring the old field in `R3` with `reserved <tag>; reserved "<snake_name>";`.
4. **Stage topology changes:** Adding a new pipeline stage requires deploying the consumer stage in `R1` (registered in `Stages` and leasing partitions across all `MQ_TENANTS`, with no publisher yet), enabling publishers in `R2`, and when retiring a stage, stopping publishers in `R2` and waiting until unacknowledged, held, and DLQ rows for that topic reach zero across all shards before removing the `Stages` row in `R3` (see [Case Study 5](case-study-pipeline-stage-evolution.md)).

#### C. RPC and Web UI Boundary Rules

1. **Protobuf wire invariants:** Never change a field's number, wire type, or `snake_case` name; never reuse deleted field numbers or names (`reserved` both).
2. **Versioned opaque tokens:** Stateless tokens echoed across replicas—such as `ListResponse.next_page_token` (`listPageTokenVersion`)—must follow two-phase rollout: `R1` adds decoding support for `Version: N+1` while continuing to mint `Version: N`; only `R2` (once zero `R0` Gateway pods remain) begins minting `Version: N+1` (see [Case Study 4](case-study-rpc-and-cursor-skew.md)).
3. **New RPC methods and `Unimplemented`:** Servers (`gateway`, `stovepipe`) roll out `R1` implementing a new RPC before `web` or CLI clients call it in `R2`. Clients calling optional status RPCs during mixed rollouts must distinguish gRPC `Unimplemented` (older server replica) from `Unavailable` or `Ok`, as `GetQueueStatus` already specifies ([Pausing and Unpausing a Queue](../submitqueue/queue-pause-and-unpause.md#read-only-status)).

---

## 5. Vendor-Extensible Schema and Migration Tooling (`//tool/migrate`)

- Runtime service binaries never execute DDL (`CREATE`, `ALTER`, `DROP`); separating schema administration into a dedicated Bazel-built CLI (`//tool/migrate` backed by `platform/migration`) enforces least-privilege DML credentials in production and prevents thundering-herd DDL races on pod startup.
- Built-in SQL seams derive deterministic migrations directly by diffing declarative `schema/*.sql` definitions between revisions (or against live shard `INFORMATION_SCHEMA`), eliminating hand-written migration drift.
- Vendors who override storage or message-queue extensions (e.g. DynamoDB, Bigtable, Spanner, Kafka, or external online-DDL pipelines such as Vitess `ApplySchema` or `gh-ost`) plug into a narrow `migration.Driver` interface or export structured migration plans without touching core orchestration code.
- The tool enforces phase safety automatically: `--phase=expand` rejects destructive operations, and `--phase=contract` refuses to run until fleet version checks confirm zero replicas still depend on the retiring schema epoch.

### Architecture of `platform/migration` and `//tool/migrate`

SubmitQueue's extension philosophy ([AGENTS.md](../../../AGENTS.md#extensions)) separates contracts from implementations and keeps host routing in the wiring layer. Migration tooling follows the exact same split:

```
┌──────────────────────────────────────────────────────────────────────┐
│                   Deployer CLI Host (//tool/migrate                  │
│             or vendor's custom cmd/sq-migrate/main.go)               │
│  wires target shard DSNs / cloud clients + FleetObserver + Drivers   │
└───────────────┬──────────────────────────────┬───────────────────────┘
                │                              │
                ▼                              ▼
┌───────────────────────────────┐  ┌───────────────────────────────────┐
│      platform/migration       │  │      Backend Drivers (Seam)       │
│  • Manifest & Path Resolver   │  │  • mysql.Driver (built-in SQL     │
│  • Phase Gate (Expand vs      │  │    AST diff + per-shard executor) │
│    Contract safety rules)     │  │  • planexport.Driver (emits raw   │
│  • FleetObserver check        │  │    SQL / JSON for Vitess, gh-ost) │
│  • Backfill Runner framework  │  │  • vendor custom Driver (DynamoDB │
│                               │  │    GSI/table, Spanner, Kafka...)  │
└───────────────────────────────┘  └───────────────────────────────────┘
```

### Core Interfaces (`platform/migration`)

Rather than polluting runtime `storage.Storage` or `messagequeue.Queue` interfaces with DDL methods, migration capabilities live in `platform/migration`:

```go
// Phase classifies a migration step under the 3-stage protocol.
type Phase string

const (
    PhaseExpand   Phase = "expand"   // Additive only; safe while R_{N-1} runs.
    PhaseBackfill Phase = "backfill" // Online idempotent data migration after R_N converges.
    PhaseContract Phase = "contract" // Destructive cleanup after R_{N+1} drops all references.
)

// SeamTarget identifies one versioned storage or queue seam on one physical shard.
type SeamTarget struct {
    Seam    string // e.g. "submitqueue.orchestrator.storage"
    ShardID string // e.g. "shard-00-80" or "default"
}

// Operation is a single backend-specific change unit classified by safety.
type Operation struct {
    Summary     string // Human-readable description (e.g. "ADD COLUMN request.priority")
    Statement   string // Backend DDL / API payload (SQL for MySQL/Vitess, JSON spec for KV/Kafka)
    Destructive bool   // True for DROP COLUMN, DROP TABLE, type narrowing, topic deletion
}

// Driver is implemented once per backend technology (MySQL, Vitess DDL API, DynamoDB, Kafka).
// Vendors overriding storage or queues implement Driver for their backend without altering
// SubmitQueue's core planner, phase verifier, or compatibility manifest logic.
type Driver interface {
    Inspect(ctx context.Context, target SeamTarget) (appliedVersion int, actual StateSnapshot, err error)
    Plan(ctx context.Context, target SeamTarget, actual StateSnapshot, desired DesiredSpec, phase Phase) ([]Operation, error)
    Apply(ctx context.Context, target SeamTarget, version int, phase Phase, ops []Operation) error
}

// FleetObserver reports the set of CodeVersions currently live for a service or consumer group.
type FleetObserver interface {
    LiveVersions(ctx context.Context, service string) ([]string, error)
}
```

### Declarative SQL Diffing for Reference MySQL Backends

Each built-in MySQL schema directory (`submitqueue/gateway/extension/storage/mysql/schema`, `submitqueue/orchestrator/extension/storage/mysql/schema`, `submitqueue/extension/conflict/tango/mysql/schema`, `platform/extension/counter/mysql/schema`, `platform/extension/messagequeue/mysql/schema`, `stovepipe/extension/storage/mysql/schema`) embeds its `*.sql` files via `//go:embed *.sql`.

When invoked against MySQL shards, `mysql.Driver` parses both the live shard's `SHOW CREATE TABLE` snapshot (or baseline revision's `*.sql` in offline `plan` mode) and the target revision's embedded `*.sql` into normalized table ASTs, then enforces four mechanical invariants:

1. **Append-order check:** New columns must appear after all existing columns in the target `.sql`; `ALTER TABLE ... ADD COLUMN` is emitted without `FIRST` or `AFTER` so upgraded shards and freshly bootstrapped shards have identical column order ([AGENTS.md](../../../AGENTS.md#sql-schema-changes)).
2. **Shard-key invariance (`queueshard`):** Primary keys cannot change online on a live table, and any new table or index must lead with the seam's shard column (`queue` or `tenant`). Narrowing or re-encoding an existing primary-key column requires either a dual-written replacement table or an explicit fenced maintenance-window procedure such as [`//tool/identifier-migration`](../../../tool/identifier-migration/README.md).
3. **Expand safety check:** Under `--phase=expand`, adding a `NOT NULL` column without a `DEFAULT` on an existing table is rejected (because `R0` replicas omit the column on `INSERT`), and any `DROP COLUMN`, `DROP TABLE`, or column-type narrowing fails planning immediately.
4. **Contract gate check:** Under `--phase=contract`, columns/tables present on the shard but absent in the target `.sql` generate `DROP COLUMN` / `DROP TABLE` statements **only** if `FleetObserver` confirms every running replica's `MinSchema` is greater than or equal to the contract epoch.

### How Vendor Overrides Integrate

| Vendor Override | How `//tool/migrate` Adapts |
|---|---|
| **Managed Online SQL DDL (Vitess `ApplySchema`, `gh-ost`, `pt-online-schema-change`)** | Run `bazel run //tool/migrate -- plan --seam=submitqueue.orchestrator.storage --phase=expand --format=sql`. The tool diffs schemas, enforces expand/contract safety rules, and outputs verified `ALTER TABLE` statements that the deployer submits to its online DDL controller, followed by `migrate record-ledger` once cutover finishes. |
| **Schemaless Key-Value / Document Store (DynamoDB, Bigtable, MongoDB)** | Attribute additions require no column DDL (`Plan` emits zero DDL ops for scalar attributes and provisions new tables/column-families during `PhaseExpand`). However, Stage 1 dual-write, Stage 2 CAS backfill (`BackfillRunner` invokes the vendor's `storage.Factory` interface directly!), and Stage 3 cleanup remain identical because backfills operate over the behavioral `Storage` contracts rather than raw SQL. |
| **External Message Broker (Kafka, Pulsar, SQS)** | A vendor `kafka.MigrationDriver` maps desired `TopicKeys` from compiled proto descriptors ([Message Queue Contract](../messagequeue-contract.md)) to broker topic creation and partition-count expansion during `PhaseExpand`, rejecting partition shrinkage or topic deletion outside `PhaseContract`. |
| **Per-Queue Heterogeneous Storage (`Factory.For` routing)** | Because `SeamTarget` pairs `(Seam, ShardID)` and backfills iterate per configured `queue`, a deployer routing high-throughput queues to Bigtable and small queues to MySQL runs each queue's driver independently under one unified manifest check. |

---

## 6. Upgrade Procedure: Existing Version to Target Version

- Upgrading from `v_current` to `v_target` begins by computing the ordered chain of **Checkpoint Releases** between them; single-stage jumps across a breaking boundary are blocked by preflight checks.
- Within each hop, deployment order follows dependency direction: **Expand Schemas/Topics → Upgrade Consumers/Servers (`runway` → `orchestrator` → `gateway` → `web`) → Verify Convergence → Run Backfills → Upgrade Producers → Contract Code → Contract Schemas**.
- Every step is idempotent and resumable per shard; if a shard or canary replica fails, traffic stays live and rollback requires only reverting binaries to the current hop's floor checkpoint.

### Step 1: Resolve the Upgrade Path (`v_current` → `v_target`)

Before touching production, run `migrate preflight --from=<v_current> --to=<v_target>`:

- **Case A — Compatible Direct Upgrade:** `v_target`'s `[MinSchema, MaxSchema]` and wire `accepts_min` intervals overlap `v_current` across every seam. No intermediate hop is required: apply any `PhaseExpand` DDL, then roll binaries directly from `v_current` to `v_target`.
- **Case B — Multi-Stage Upgrade Across Breaking Changes:** `v_target` dropped a column or wire format that `v_current` still requires (`v_target.MinSchema > v_current.MaxSchema`). The resolver walks the `previous_checkpoint` chain in `compatibility.yaml` and emits the minimal ordered sequence of checkpoint releases (`v_current (R0) → Checkpoint R1 (Expand/Dual-Write) → Checkpoint R2 (Backfill/Read-New) → v_target (R3, Contract)`), since skipping `R1` or `R2` would put `R0` and `R3` replicas concurrently against the same database or queue and cause immediate runtime errors.

### Step 2: Execute Each Checkpoint Hop

For each hop in the resolved sequence, execute the following runbook:

1. **Preflight & Canary Shard Selection:**
   - Verify all running replicas report the expected starting version via `submitqueue_build_info` and `queue_subscriber_heartbeats`.
   - Confirm zero abnormal DLQ growth and healthy replication lag across all storage and queue shards.
2. **Phase 1a — Storage & Topic Expansion (Shard by Shard):**
   - Run `migrate apply --phase=expand` against a canary shard first, then roll across remaining shards.
   - Verify `schema_ledger` records the expanded epoch as `applied` on every physical shard. Existing `v_current` replicas continue serving unaffected throughout this step.
3. **Phase 1b — Rolling Binary Deployment (Consumer-First Order):**
   - Roll out the target checkpoint binary one replica pool at a time (canary replica → 25% → 100%), waiting for health checks and zero error-rate regression at each step:
     1. **Runway** (when Runway's consumed `MergeRequest` contract or internal merger changes) or **Orchestrator** (when `MergeResult` signal payloads change—whichever side is the *consumer* of the changed message upgrades first).
     2. **Orchestrator** (upgrades all pipeline stage consumers; old partition leases drain gracefully via `pl.Stop` with a 30s drain context before container exit).
     3. **Gateway** (upgrades `log` consumer materializer and RPC server handlers before external callers use new RPCs).
     4. **Stovepipe** (independent post-land pipeline; upgrades consumers before external ingestion pollers emit new fields).
     5. **Web UI Hosts & CLI Clients** (upgrade last once all `gateway` and `stovepipe` replicas serve the required RPC surface).
4. **Phase 2a — Fleet Convergence Verification & Online Backfill:**
   - Confirm zero replicas remain on the prior binary (`sum(submitqueue_build_info{code_version=v_prev}) == 0`) and zero active subscriber heartbeats report `v_prev`.
   - Run `migrate backfill --queue=<q>` across all configured queues/shards. Backfill workers iterate cursor-paginated primary keys with bounded QPS and optimistic-locking `Update` calls so live traffic experiences zero lock contention.
   - For queue topic migrations, verify `queue_offsets` have caught up past the last message on any deprecated topic across every `tenant` in `MQ_TENANTS`.
5. **Phase 2b / 3a — Advance Through Read-Cutover (`R2`) and Code-Contract (`R3`):**
   - Roll out `R2` (readers/producers cut over to the new schema/wire fields while keeping dual-writes active). Bake for at least one full request lifecycle window (exceeding maximum build timeout + hold duration).
   - Roll out `R3` (removes legacy SQL column references and legacy wire fallbacks). Confirm zero `R2` replicas remain.
6. **Phase 3b — Storage & Topic Contraction (Shard by Shard):**
   - Run `migrate apply --phase=contract` on a canary shard, observe zero SQL/storage errors, then apply across all remaining shards to drop retired columns, tables, or topics.

### Emergency Rollback Playbook

| Failure Detected During | Immediate Action | Data & Queue Impact |
|---|---|---|
| **Stage 1a (Expand DDL on Shard K)** | Abort remaining shards; cancel online DDL on Shard K. | Zero impact: binaries are still on `R0` and ignore expanded columns/tables. |
| **Stage 1b (`R1` Binary Rollout)** | Roll binary deployment back to `R0`; leave expanded schema in place. | Zero data loss: `R1` dual-wrote all `R0` columns and emitted `R0`-compatible wire payloads. |
| **Stage 2a (Online Backfill)** | Stop backfill job; fix defect and re-run (backfill is idempotent). | Zero impact: fleet is on `R1` reading authoritative `old` fields. |
| **Stage 2b (`R2` Read/Producer Cutover)** | Roll binary deployment back to `R1` (never directly to `R0`!). | Zero data loss: `R2` continued dual-writing `old` columns, and `R1` already decodes `R2`'s new wire messages and cursors. |
| **Stage 3a (`R3` Code Contract, before DDL)** | Roll binary deployment back to `R2`, then run `migrate backfill` for the rollback window before re-attempting `R3` or retreating to `R1`. | Rows mutated by `R3` left legacy columns at their default sentinel; staying on `R2` (which reads `new`) is immediately consistent. |
| **Runaway Pipeline Bug in Production** | Engage per-queue `queuepause` (`FreezeProcessing: true`, optionally `RejectLands: true` — see [Pausing and Unpausing a Queue](../submitqueue/queue-pause-and-unpause.md)) for affected queues while rolling binaries back. | In-flight deliveries postpone via `delivery.Hold` without burning retry budget or dead-lettering; unfreezing resumes processing cleanly on the rolled-back binary. |

---

## 7. Boundary Failure Case Studies

Each case study below investigates a concrete deployment failure mode grounded in SubmitQueue's storage contracts, sharding rules, queue serialization, RPC pagination, and pipeline stage wiring, and demonstrates how the three-stage protocol prevents it:

| Case Study | Boundary | Failure Mode Analyzed |
|---|---|---|
| **[Case Study 1: Full-Snapshot Optimistic Locking and Field Clobbering](case-study-storage-snapshot-clobber.md)** | Storage (`Update` & JSON/KV) | How `Update` replacing every non-key field causes `v1` replicas to silently wipe `v2` data in JSON columns (`speculation_path_set.paths`, `request_summary.metadata`) and whole-item KV backends during mixed-version contention. |
| **[Case Study 2: Sharded DDL Skew, Missing Defaults, and State-Bucket Splitting](case-study-sharded-ddl-and-enum-skew.md)** | Sharded Storage & State Machines | How non-atomic DDL across Vitess/MySQL shards, `NOT NULL` columns without `DEFAULT`, `AFTER` column-order drift, and new `BatchState` buckets in `queue_batch_state` break live traffic. |
| **[Case Study 3: Queue Payload Skew, Protojson Enum Collapse, and Lease Handoffs](case-study-queue-contract-skew.md)** | Message Queue (`protojson` & Leases) | How adding a proto enum value (`FailureKind` / `Outcome` on Runway queues) silently zeroes to `UNSPECIFIED` on older consumers, and how `delivery.Hold` hands in-flight messages across replica versions. |
| **[Case Study 4: RPC Endpoint Skew, Continuation Token Ping-Pong, and Tightened Validation](case-study-rpc-and-cursor-skew.md)** | RPC & Web UI (`gateway.proto`) | How load-balanced `List` calls fail with `InvalidArgument` when `listPageTokenVersion` bumps in one step, how `Unimplemented` behaves during `GetQueueStatus` rollouts, and how tightening `Land` validation breaks active clients. |
| **[Case Study 5: Pipeline Stage Addition, Splitting, and Retirement](case-study-pipeline-stage-evolution.md)** | Pipeline Topology (`Stages` & DLQ) | How publishing to a new topic before all replicas register its consumer stalls queues, how stage splits risk duplicate side effects, and how retiring a stage strands held or DLQ messages. |
