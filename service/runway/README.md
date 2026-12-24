# Runway Service

Runnable wiring for the **Runway** domain — a single-service, consumer-only landing service. Runway has no gateway/orchestrator split: the domain *is* the service. It exposes a thin `Ping` RPC for health checks and does its real work as a queue consumer, draining the merge pipeline queues that the SubmitQueue orchestrator publishes to.

## What it does

Runway registers two consuming subscriptions against the shared MySQL-backed message queue:

- **merge-conflict-check** (`TopicKeyMergeConflictCheck`) — handled by `runway/controller/mergeconflictcheck`.
- **merge** (`TopicKeyMerge`) — handled by `runway/controller/merge`.

Each controller applies the request's ordered steps via a `Merger` and publishes a `MergeResult` to the corresponding signal queue (`merge-conflict-check-signal` / `merge-signal`). A second, DLQ consumer drains the inbound topics' dead-letter queues (`merge-conflict-check_dlq`, `runway-merge_dlq`) and republishes a `FAILED` result to the matching signal queue, so a dead-lettered request still resolves the client's correlation id.

These topic keys and their wire contracts are owned by the queue's producer side and published under `api/runway/messagequeue/` (the external, cross-domain contract).

### Merger backend

The merge work is done by the [`merger`](../../runway/extension/merger) extension, resolved **per queue** — so one Runway can serve several repositories by giving each queue its own merge target. By default every queue gets the **noop** merger (always succeeds — for local dev and compose). Point `MERGE_CONFIG_PATH` at a merge configuration file to wire real **git** merge targets or **github** (REST API, stack-aware) ones, or set `MERGE_CHECKOUT_PATH` to configure a single one from the environment (see Configuration). Setting `MERGER=git` makes Git configuration mandatory: startup fails unless one of those sources defines at least one Git target.

Two queues naming the same checkout resolve to the *same* merger instance, which is what serializes them against each other: a git merger locks the working tree it owns, and two instances over one tree would reset it out from under each other mid-merge. Naming one checkout for two *different* targets is rejected at startup.

### Merge configuration file

`MERGE_CONFIG_PATH` names a YAML file with a `defaults` block and per-queue overrides. A queue's `merger` block replaces the default wholesale rather than merging field by field.

```yaml
defaults:
  merger: {type: noop}            # noop | git | github
queues:
  - name: demo-queue
    merger:
      type: git
      remoteUrl: https://github.com/uber/sq-sandbox.git
      target: main
      checkoutPath: /var/runway/checkouts/sq-sandbox
      defaultStrategy: SQUASH_REBASE
      tokenEnv: GITHUB_TOKEN
  - name: oss-queue
    merger:
      type: github
      owner: my-org
      repo: my-repo
      target: main
      defaultStrategy: SQUASH_REBASE
      tokenEnv: GITHUB_TOKEN
      # apiBaseUrl: https://api.github.com   (default)
      # host: github.com                      (default; the host change URIs name)
```

A `github` target needs no checkout: it lands each step as one GitHub stack through the REST API (see the [github merger](../../runway/extension/merger/github)). `tokenEnv` becomes a bearer token on its HTTP client; `httpTimeout`, `pollInterval`, `maxPollDuration` and `bypassRules` tune it.

The file holds **no secret**: `tokenEnv` names the environment variable carrying the credential, so the file stays committable and rotating the token needs no edit. Omitting `remoteUrl` means the checkout is provisioned by something else and is used as it stands.

Instead of `tokenEnv`, a `git` or `github` target can authenticate as an installation of a GitHub App, for organizations that do not allow long-lived personal tokens:

```yaml
    merger:
      type: git
      remoteUrl: https://github.com/uber/sq-sandbox.git
      checkoutPath: /var/runway/checkouts/sq-sandbox
      githubApp:
        appId: Iv23liExampleClientID      # the app's client ID or numeric app ID
        installationId: 12345678          # the app's installation on the repository's owner
        privateKeyEnv: GITHUB_APP_PRIVATE_KEY
        # apiBaseUrl: https://api.github.com   (default; set it for GitHub Enterprise Server)
```

`githubApp` and `tokenEnv` are mutually exclusive, and a `git` target with an app needs `remoteUrl`. `privateKeyEnv` names the variable carrying the app's PEM-encoded private key, so the file still holds no secret. The app needs the same repository permissions as a fine-grained token (see [the quickstart](../../doc/howto/QUICKSTART.md#what-you-need)). Targets naming the same installation share one token.

### Checkout provisioning

A git merge target's checkout is created at startup if it is not already there: the repository is initialised, the remote configured, the credential written, and the target branch checked out. It is idempotent, so restarting against a persisted volume costs nothing and a rotated token takes effect.

The merger brings the credential up to date immediately before every command that reaches the remote (`fetch`, `push`, `ls-remote`), which is what keeps a `githubApp` installation token, valid for an hour, from expiring under it. The token is reused until ten minutes before it expires, and the fragment is rewritten only when the token changes, by a rename, so a git process reading it sees the old token or the new one, never a partial file. A token that cannot be obtained fails the request as retryable, never as a conflict.

The credential never goes into the remote URL. The merger folds git's stderr into the errors it returns, so a URL-embedded token would be reprinted into logs and dead-letter payloads by any failed fetch. Instead it is written as an HTTP `Authorization` header into a `0600` config fragment inside `.git/`, which the repository config includes — keeping it out of the command line too.

For SSH, leave `tokenEnv` unset and use an `ssh://` remote: the merger already passes `SSH_AUTH_SOCK` and `GIT_SSH_COMMAND` through to git, so an agent or a mounted deploy key works with no further configuration.

Because Runway only consumes queues and serves `Ping`, it needs a **queue** database but no application/storage database.

## Layout

```
runway/
├── server/
│   ├── main.go             # gRPC server (Ping) + merge/DLQ consumer wiring
│   ├── Dockerfile
│   └── docker-compose.yml  # Runway service + queue MySQL
└── client/
    └── main.go             # Ping client (default :8086)
```

The Runway controllers themselves live under [`runway/controller/`](../../runway/controller); this directory only contains the runnable wiring and a Docker Compose stack for manual testing.

## Configuration

| Variable          | Required | Description                                   | Default                  |
|-------------------|----------|-----------------------------------------------|--------------------------|
| `QUEUE_MYSQL_DSN` | yes      | Queue database DSN                            | —                        |
| `LOG_LEVEL`       | no       | Service log level: `debug`, `info`, `warn` or `error` | `info` |
| `LOG_FORMAT`      | no       | Log encoding: `json` or `console`             | `json` (`console` in Docker Compose) |
| `QUEUE_LOG_LEVEL` | no       | Message-queue logger level; can only raise the queue logger above `LOG_LEVEL`, so queue debug output needs both set to `debug` | `info` |
| `PORT`            | no       | gRPC listen address                           | `:8086`                  |
| `HOSTNAME`        | no       | Subscriber name for the queue consumer        | `runway-<unix_ts>`       |
| `MERGER`          | no       | Explicit merger selection. `git` requires `MERGE_CHECKOUT_PATH` or a `MERGE_CONFIG_PATH` file containing at least one Git target; `noop` forces synthetic success; `fake` is test-only. Unset resolves from the merge configuration and retains the noop fallback. | — |
| `MERGE_CONFIG_PATH` | no | Path to the per-queue merge configuration file (see above). Takes precedence over the `MERGE_*` variables below, which configure a single target. | — |
| `MERGE_CHECKOUT_PATH` | no   | Absolute path to the git checkout the merger owns. When unset (and no config file), the noop merger is used. | — (noop) |
| `MERGE_REMOTE`    | no       | Git remote to fetch/push                       | `origin`                 |
| `MERGE_TARGET`    | no       | Destination branch on the remote               | `main`                   |
| `MERGE_DEFAULT_STRATEGY` | no | Strategy a `DEFAULT` step resolves to: `REBASE`, `SQUASH_REBASE`, `MERGE`, or `PROMOTE` | `REBASE` |
| `MERGE_COMMITTER_NAME` | no  | Committer name for service-created commits      | `SubmitQueue Runway`     |
| `MERGE_COMMITTER_EMAIL` | no | Committer email for service-created commits     | `runway@submitqueue.invalid` |
| `GIT_EXECUTABLE` / `GIT_EXEC_PATH` / `GIT_TEMPLATE_DIR` | no | Absolute paths pinning the git runtime. Each is derived from the installed git when unset — the executable from `PATH`, the exec path from `git --exec-path`, the templates from the matching install prefix. | derived |
| `MERGE_CHECK_STALENESS` | no | Verify each change's provider ref still points at the commit its URI names before applying | `true` |
| `MERGE_ALLOW_UNRELATED_HISTORIES` | no | Let a `MERGE` step integrate a change sharing no ancestry with the target (repository imports). Leave off unless the queue exists to perform imports. | `false` |
| `MERGE_FETCH_REFSPECS` | no | Comma-separated extra refspecs fetched each cycle. Only needed for a remote that refuses to serve an unadvertised commit by SHA. | — |

## Running

### Docker Compose (recommended)

```bash
make local-runway-start   # builds the Linux binary, starts runway + queue MySQL, applies the queue schema
make local-runway-stop    # tears the stack down
```

`local-runway-start` prints the ephemeral host ports for the gRPC server and the queue MySQL. Only the queue schema is applied — there is no Runway app schema.

### Bazel / Go

```bash
bazel build //service/runway/server:runway
bazel build //service/runway/client:runway

go run ./service/runway/server
```

## Testing the Ping RPC

```bash
go run ./service/runway/client -addr localhost:8086 -message "hello"
# or
make run-client-runway SERVER_ADDR=localhost:8086 MESSAGE=hello

# grpcurl
grpcurl -plaintext -d '{"message": "hello"}' localhost:8086 uber.runway.Runway/Ping
```

## Shutdown

The server handles `SIGINT` / `SIGTERM` gracefully: it drains in-flight RPCs, then stops the queue consumers — primary and DLQ, 30s timeout each. It exits `0` on clean shutdown, `143` (128 + SIGTERM) when stopped by signal, and `1` on startup/runtime errors (details on stderr). Shutdown errors override the signal exit code.
