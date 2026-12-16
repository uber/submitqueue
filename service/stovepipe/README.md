# Stovepipe Service

Runnable wiring for the **Stovepipe** domain — a single-service domain (the domain *is* the service). The server exposes four RPCs and runs the internal pipeline stages as queue consumers:

- **`Ping`** — health check.
- **`Ingest`** — resolves a queue's head commit, persists a `Request` (and its head URI) to storage, and publishes the request to the **process** stage.
- **`GetRequestHistoryByID`** — returns the retained request log for one request ID.
- **`GetRequestHistoryByURI`** — returns retained histories selected by an exact commit URI.
- **process consumer** (`TopicKeyProcess`) — reloads the persisted `Request` from storage and runs the process stage (`stovepipe/controller/process`).
- **build consumer** (`TopicKeyBuild`) — reloads the persisted `Request` and triggers the build-runner, then publishes to `buildsignal`.
- **buildsignal consumer** (`TopicKeyBuildSignal`) — polls/records the build's terminal status and releases the queue's in-flight slot, then publishes to `record`.
- **buildanalysis consumer** (`TopicKeyBuildAnalysis`) — periodically detects and persists build issues, then publishes queue-partitioned issue-tracking notifications.
- **issuetrack consumer** (`TopicKeyIssueTrack`) — applies reported build issues to current issue state and history, closing absent issues only when final reconciliation permits it.
- **projectanalysis consumer** (`TopicKeyProjectAnalysis`) — attributes issues to projects and retains per-project validation results before repository recording.
- **projecttrack consumer** (`TopicKeyProjectTrack`) — waits for terminal project analysis, then updates project summaries and the broken-project index in request admission order.
- **fix consumer** (`TopicKeyFix`) — selects an eligible issue and records one repair association per build using the reference host's no-op executor.
- **record consumer** (`TopicKeyRecord`) — writes the whole-repository validation fact and, for a green fact, advances the queue's last-green bookmark and promotion ref.
- **hook consumer** (`TopicKeyHook`) — receives `validation.repository.started` from process and `validation.repository.recorded` or `validation.repository.cancelled` from record. The current resolver invokes only `noop`, so these events have no external side effect. Its topic name is domain-qualified (`stovepipe-hook`) because the key is shared across domains.
- **periodic metrics consumers** — collect queue health, issue age, and [scheduling health](../../stovepipe/controller/schedulingmetrics/README.md) through the shared periodic controller. Startup seeds one recurring delivery per task and queue, with independent topics and consumer groups.
- **DLQ consumers** — registered for process, build, buildsignal, buildanalysis, issuetrack, projectanalysis, projecttrack, record, and hook, with stage-specific recovery behavior. Issue- and project-tracking recovery abandon incomplete passes while preserving accepted changes; they do not rerun the remaining batches.

A [request ID](../../doc/rfc/stovepipe/request-identity.md) is a positive signed 64-bit ordinal in its queue; Protobuf JSON represents it as a decimal string.

The ingest → process → build → buildsignal → record flow stays inside one service and one store, so messages carry thin identifiers: request IDs on process, build, and record; a build ID on buildsignal. Consumers reload the full entity from storage, which keeps messages small and redelivery idempotent. The topic keys and internal wire contract are owned by the domain under `stovepipe/core/messagequeue/`.

Stovepipe therefore needs two MySQL databases: a **storage** database (the `queue`, `request`, `request_uri`, `request_log`, `build`, and `validation_fact` tables) and a **queue** database (messaging infrastructure).

## Wiring notes

`server/main.go` is the composition root and supplies the concrete extension implementations. Demo implementations must be replaced for any real deployment:

- **`inMemoryCounter`** — a process-local `counter.Counter` for sequence numbers; not durable. A real deployment uses a persistent implementation (e.g. `platform/extension/counter/mysql`).
- **`fakeSourceControlFactory`** — seeds each queue with a deterministic single-commit history so ingest resolves a stable head URI (and re-ingesting the same queue exercises the dedup path). A real deployment supplies a VCS-backed `sourcecontrol.Factory`, which is also where a queue's promotion ref is resolved. The fake factory shares one in-memory instance per queue.
- **`noopRepairExecutorFactory`** — accepts repairs without launching work and returns `noop/<buildID>`. The fix controller stores per-item submission decisions under registration ID `noop`. A different registration ID has independent eligibility. The default no-op issue detector reports no failures, so the reference stack does not normally reach repair submission.

## Layout

```
stovepipe/
├── docker-compose.yml      # Stovepipe service + storage MySQL + queue MySQL
├── docker-compose.debug.yml # Debug variant with delve
├── server/
│   ├── main.go             # gRPC server (Ping, Ingest) + pipeline consumer wiring
│   └── Dockerfile
└── client/
    └── main.go             # Ping client (default :8083)
```

The Stovepipe controllers live under [`stovepipe/controller/`](../../stovepipe/controller): `ingest.go` contains the RPC controller, while `process/`, `build/`, `buildsignal/`, `record/`, and `dlq/` contain queue controllers. Its extensions live under [`stovepipe/extension/`](../../stovepipe/extension); this directory only contains runnable wiring and a Docker Compose stack for manual testing.

## Configuration

| Variable            | Required | Description                              | Default              |
|---------------------|----------|------------------------------------------|----------------------|
| `STORAGE_MYSQL_DSN` | yes      | Storage database DSN | — |
| `QUEUE_MYSQL_DSN`   | yes      | Queue database DSN                       | —                    |
| `MQ_TENANTS`        | yes      | Comma-separated queue names served by this instance | — |
| `QUEUE_LOG_LEVEL`   | no       | Message-queue logger level; can only raise the queue logger above `LOG_LEVEL`, so queue debug output needs both set to `debug` | `info`               |
| `LOG_LEVEL`         | no       | Service log level: `debug`, `info`, `warn` or `error` | `info` |
| `LOG_FORMAT`        | no       | Log encoding: `json` or `console`        | `json` (`console` in Docker Compose) |
| `PORT`              | no       | gRPC listen address                      | `:8083`              |
| `HOSTNAME`          | no       | Subscriber name for the queue consumers  | `stovepipe-<unix_ts>` |

## Queue and stage configuration

`MQ_TENANTS` defines the queues served by this instance. Stage settings use built-in values unless overridden through a YAML file selected with `-config`.

The file supports shared settings under `stages` and optional per-queue overrides under `queues`. Omitted fields inherit shared settings or built-in values. Per-queue overrides must reference a registered queue.

Configuration is validated at startup; changes require a restart. See the [configuration provider](../../stovepipe/extension/queueconfig/README.md) for details.

## Running

### Docker Compose (recommended)

```bash
make local-stovepipe-start   # builds the Linux binary, starts the service + both MySQL DBs, applies storage + queue schemas
make local-stovepipe-stop    # tears the stack down
make local-stovepipe-logs    # follow logs
```

The compose service key is **`stovepipe-service`**, so under the default project **`stovepipe`** the container is **`stovepipe-stovepipe-service-1`**. Inside the container the server listens on `:8080`, published on a random ephemeral host port.

### Breakpoint debugging (dlv debugger)

```bash
make local-stovepipe-debug-start
```

Attach with `.vscode/launch.json` (**Debug: attach (dlv in docker)**), then send a request using the gRPC port from the make output.

```bash
# Ingest example
grpcurl -plaintext -d '{"queue":"monorepo/main"}' localhost:PORT uber.submitqueue.stovepipe.Stovepipe/Ingest

# Retained history by request ID
grpcurl -plaintext -d '{"queue":"monorepo/main","request_id":"1"}' localhost:PORT uber.submitqueue.stovepipe.Stovepipe/GetRequestHistoryByID

# Retained history by exact commit URI
grpcurl -plaintext -d '{"queue":"monorepo/main","uri":"git://monorepo/main/HEAD"}' localhost:PORT uber.submitqueue.stovepipe.Stovepipe/GetRequestHistoryByURI
```

History lookup is defined by retained `request_log` rows. A request with no retained rows is not discoverable through these RPCs, even if operational request data still exists.

### Bazel / Go

```bash
bazel build //service/stovepipe/server:stovepipe
bazel build //service/stovepipe/client:stovepipe

go run ./service/stovepipe/server
```

## Testing the Ping RPC

```bash
go run ./service/stovepipe/client -addr localhost:8083 -message "hello"
# or
make run-client-stovepipe SERVER_ADDR=localhost:8083 MESSAGE=hello

# grpcurl
grpcurl -plaintext -d '{"message": "hello"}' localhost:8083 uber.submitqueue.stovepipe.Stovepipe/Ping
```

## Shutdown

The server handles `SIGINT` / `SIGTERM` gracefully: it drains in-flight RPCs, then stops the primary pipeline consumer followed by the DLQ consumer (30-second limit for each). It exits `0` on clean shutdown, `143` (128 + SIGTERM) when stopped by signal, and `1` on startup/runtime errors (details on stderr). Shutdown errors override the signal exit code.

## Queue status

Queue enablement is stored separately from validation results. The first `Ingest` call initializes a configured queue as disabled before applying any supplied enablement decision, and preserves existing state. `GetQueueStatus` returns the current summary, or the state covering a supplied commit through the existing source-control integration; it returns `NOT_FOUND` until initialization completes. History and summary writes can be retried after an interruption, so the summary may briefly lag internal state. Apply the schemas before starting the service; the local Make targets handle this order. See [queue status](../../doc/rfc/stovepipe/queue-state.md).

## Recording repair results

`RecordFixReport` stores an immutable executor report before scheduling fix tracking; an identical replay retries a missed enqueue. The executor may report multiple occurrences for the same fix. Use a stable `report_id` for each occurrence and reuse it on delivery retries; omitting it selects the original singleton report. Conflicting payloads for the same `(queue, executor_id, fix_id, report_id)` are rejected. Tracking starts only on callback, not on submission. Request history shows fix acceptance and then one availability event per associated fix and change URL; availability does not establish issue recovery. Do not enable named reports until every worker understands report-scoped queue messages and progress; older workers discard the new field. Enable traffic only after **all** writers schedule fix tracking and the final schema and workers are deployed; API-only writers cannot wake their old rows. The reference host permits this method only over loopback TCP; other deployments must authorize trusted executor workloads.
