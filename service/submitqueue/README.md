# SubmitQueue Services

Runnable wiring for the **SubmitQueue** domain's two services — the Gateway (entry point for land requests) and the Orchestrator (coordinates the pipeline) — wired with MySQL-backed extensions. The full Docker Compose workflow also starts Runway, which performs merge-conflict checks and merges on SubmitQueue's behalf.

## Starting

### Docker Compose (recommended)

```bash
make local-submitqueue-start   # builds binaries and starts Gateway, Orchestrator, Runway, and both databases
make local-submitqueue-ps      # verify services are running
make local-submitqueue-logs    # view logs
```

### Standalone

Each service requires the application and queue MySQL databases. Service-specific configuration is supplied through environment variables:

| Variable | Service | Required | Description | Default |
|----------|---------|----------|-------------|---------|
| `MYSQL_DSN` | both | yes | Application database DSN | — |
| `QUEUE_MYSQL_DSN` | both | yes | Queue database DSN | — |
| `QUEUE_CONFIG_PATH` | Gateway | yes | YAML registry of accepted queue names | — |
| `QUEUE_PAUSE_CONFIG_PATH` | both | no | YAML file of per-queue pause switches, re-read on every land and every gated delivery | pausing disabled when unset |
| `PROFILES_CONFIG_PATH` | Orchestrator | no | YAML extension profiles and per-queue routing | built-in example profiles |
| `HOSTNAME` | both | no | Base subscriber name; Gateway appends its PID | time-based service name |
| `QUEUE_LOG_LEVEL` | both | no | Message-queue logger level; can only raise the queue logger above `LOG_LEVEL`, so queue debug output needs both set to `debug` | `info` |
| `LOG_LEVEL` | both | no | Service log level: `debug`, `info`, `warn` or `error` | `info` |
| `LOG_FORMAT` | both | no | Log encoding: `json` or `console` | `json` (`console` in Docker Compose) |
| `CONSUMER_GATE_DIR` | both | no | Directory holding per-consumer gate files | gating disabled when unset |
| `GITHUB_TOKEN` | Orchestrator | profile-dependent | Default credential for GitHub integrations selected by a profile | — |
| `GITHUB_BASE_URL` | Orchestrator | no | GitHub API base URL | `https://api.github.com` |
| `PORT` | both | no | gRPC listen address | `:8081` (Gateway), `:8082` (Orchestrator) |

```bash
export MYSQL_DSN='root:root@tcp(127.0.0.1:3306)/submitqueue?parseTime=true'
export QUEUE_MYSQL_DSN='root:root@tcp(127.0.0.1:3307)/submitqueue?parseTime=true'

# Start gateway (default :8081)
export QUEUE_CONFIG_PATH=service/submitqueue/gateway/server/queues.yaml
go run ./service/submitqueue/gateway/server

# Start orchestrator with its built-in example profiles (default :8082)
go run ./service/submitqueue/orchestrator/server
```

### GitHub credentials

A profile block that talks to GitHub — the `github` change provider, the `git` change provider on an HTTPS remote, the `github` validator and the `githubactions` build runner — authenticates in one of two ways:

- `tokenEnv` names an environment variable holding a token. GitHub blocks default it to `GITHUB_TOKEN`.
- `githubApp` authenticates as an installation of a GitHub App, for organizations that do not allow long-lived personal tokens:

```yaml
defaults:
  changeProvider:
    type: github
    github:
      githubApp:
        appId: Iv23liExampleClientID      # the app's client ID or numeric app ID
        installationId: 12345678          # the app's installation on the repository's owner
        privateKeyEnv: GITHUB_APP_PRIVATE_KEY
        # apiBaseUrl: https://api.github.com   (default; set it for GitHub Enterprise Server)
```

The two are mutually exclusive, and a block with `githubApp` gets no `GITHUB_TOKEN` default. As with `tokenEnv`, the file holds no secret: `privateKeyEnv` names the variable carrying the app's PEM-encoded private key. Installation tokens last an hour; they are minted when first needed and replaced ten minutes before they expire. Blocks naming the same installation share one token.

## Stopping

Both services handle `SIGINT` (Ctrl+C) and `SIGTERM` gracefully:

1. The gRPC server stops accepting new connections and drains in-flight RPCs.
2. The Gateway stops its request-log consumer, and the Orchestrator stops its complete queue pipeline (30-second limit for each).
3. The process exits with a code reflecting the outcome (see below).

To stop the SubmitQueue Compose stack:

```bash
make local-submitqueue-stop   # this stack only
make local-stop                # SubmitQueue, Stovepipe, and Runway
```

`make local-submitqueue-stop` is the SubmitQueue stop. The databases do not survive it, and a `PROVIDER=git` sandbox is left in place until `make local-submitqueue-clean`. `make local-stop` is reserved for stopping every local stack.

## Exit Codes

| Code | Meaning                                                                 |
|------|-------------------------------------------------------------------------|
| 0    | Clean shutdown, no errors.                                              |
| 1    | Startup failure or runtime error (details on stderr).                   |
| 143  | Stopped by signal (SIGINT or SIGTERM). This is 128 + SIGTERM per POSIX. |

When shutdown itself encounters errors (e.g. the gRPC server returns an error during graceful stop, or queue consumers time out), those override the signal exit code and the process exits with code 1. The actual errors are printed to stderr.
