# Case Study 4: RPC Endpoint Skew, Continuation Token Ping-Pong, and Tightened Validation

[← Back to Deployment Design](index.md)

## Summary

- Gateway and Stovepipe RPC replicas sit behind round-robin L7 load balancers; consecutive RPCs from the same Web UI page load or CLI loop routinely hit different binary versions (`R0` then `R1`, or `R1` then `R0`).
- Opaque tokens minted by one replica and decoded by the next—specifically `ListResponse.next_page_token` in `submitqueue/gateway/controller/list_pagination.go`—fail immediately with `InvalidArgument` if a release bumps `listPageTokenVersion` for both minting and parsing simultaneously.
- Adding a new RPC method (`GetQueueStatus`) or tightening input validation (`LandRequest`, `ListRequest`) requires strict server-before-client ordering and explicit `Unimplemented` handling in Web UI and CLI hosts.

---

## Scenario A: Load-Balanced `page_token` Ping-Pong on `SubmitQueueGateway.List`

### Context in SubmitQueue

`submitqueue/gateway/controller/list_pagination.go` encodes `ListResponse.next_page_token` as base64url JSON carrying an explicit version integer:

```go
const listPageTokenVersion = 1

type listPageToken struct {
    Version             int      `json:"version"`
    Queue               string   `json:"queue"`
    ReceivedAtOrAfterMs int64    `json:"received_at_or_after_ms"`
    ReceivedBeforeMs    int64    `json:"received_before_ms"`
    LastReceivedAtMs    int64    `json:"last_received_at_ms"`
    LastRequestID       string   `json:"last_request_id"`
    Statuses            []string `json:"statuses,omitempty"`
}
```

And `parseListPageTokenContents` enforces strict version equality:

```go
if token.Version != listPageTokenVersion {
    return listPageToken{}, fmt.Errorf("unsupported token version %d", token.Version)
}
```

Furthermore, the Web UI Change Submission History page (`/<queue>/change/github/...`) scans up to **ten consecutive `List` pages inside a single server-rendered HTTP request** ([Web UI RFC](../web-ui.md#behavior)), and users share `?page=<cursor>` URLs across team Slack channels.

### How Single-Release Token Version Bump Breaks Live Traffic

Suppose a feature changes cursor semantics and bumps `const listPageTokenVersion = 2` in a single release `R_bad`:

1. During a rolling deployment of 10 Gateway pods, 5 pods run `R0` (`Version == 1`) and 5 pods run `R_bad` (`Version == 2`).
2. A Web UI host loading `/<queue>` or `/<queue>/change/...` sends Page 1 `ListRequest` through the gRPC load balancer; it lands on Pod 6 (`R_bad`), which returns `next_page_token` encoded with `"version": 2`.
3. Milliseconds later, the Web UI host (or user clicking "Older") sends Page 2 `ListRequest{PageToken: "..."}`; the load balancer routes it to Pod 2 (`R0`).
4. Pod 2 (`R0`) decodes `"version": 2`, sees `2 != 1`, and returns gRPC `InvalidArgument: invalid page token`!
5. Conversely, any user refreshing a bookmarked `?page=<v1-token>` URL that lands on Pod 6 (`R_bad`) also receives `InvalidArgument` if `R_bad` dropped `Version == 1` support!
6. During the entire 20-minute rolling deploy, ~50% of multi-page `List` calls fail—and a 10-page change-history scan has a $1 - 0.5^9 = 99.8\%$ probability of hitting a version mismatch mid-scan!

---

## Scenario B: New RPC Method (`GetQueueStatus`) & Tightened Request Validation

### Context in SubmitQueue

1. **New RPC Method Skew:** When `SubmitQueueGateway.GetQueueStatus` was added (`api/submitqueue/gateway/proto/gateway.proto`), the Web UI began calling `GetQueueStatus` on queue page renders to show the pause banner. If the Web UI host (`web/service/submitqueue`) deploys before all Gateway pods roll out—or while Gateway is mid-rollout—requests hitting `R0` Gateway pods return gRPC `Unimplemented`. Because `GetQueueStatus` follows fail-closed semantics for backend errors ("an unavailable read must not be treated as running"), treating `Unimplemented` identically to `Internal`/`Unavailable` would break every queue page during rollout; that is why `gateway.proto` explicitly codifies `"Older servers return Unimplemented; an unavailable read must not be treated as running."`
2. **Tightened Input Validation Skew:** Suppose Gateway previously allowed `CancelRequest` or `GetRequestSummaryByIDRequest` without `queue` (parsing the queue out of legacy prefixed IDs) and switched to requiring `req.Queue != ""` alongside opaque decimal `sqid`s. Any external CI bot, merge webhook, or older Web UI pod calling `GetRequestSummaryByID({sqid: "42"})` without `queue` immediately fails with `InvalidArgument` if Gateway drops the fallback before callers upgrade.

---

## Resolution via the Three-Stage Protocol

### Upgrading Continuation Tokens (`listPageTokenVersion`: `1` → `2`)

1. **Stage 1 (`R1` — Dual-Decode `{1, 2}`, Mint `1`):**
   - Gateway `R1` accepts **both** `token.Version == 1` and `token.Version == 2` in `parseListPageTokenContents`, translating both into `RequestReceiptRange`, while `encodeListPageToken` **continues minting `Version: 1`**.
   - During `R0` + `R1` coexistence, 100% of minted tokens are `Version: 1`, which both `R0` and `R1` accept. Zero failed requests.
2. **Stage 2 (`R2` — Dual-Decode `{1, 2}`, Mint `2`):**
   - Once zero `R0` Gateway pods remain, deploy `R2`, which switches `encodeListPageToken` to mint `Version: 2` while retaining the `Version == 1` decoder (just as `list_pagination.go` retained `parseUnversionedListPageToken` during the v0→v1 transition!).
   - Bookmarked `?page=<v1-token>` URLs continue working seamlessly, and rolling `R2` back to `R1` works without errors because `R1` already decodes `Version: 2`!
3. **Stage 3 (`R3` — Retire `Version: 1` Decoder):**
   - After `R2` has baked longer than the maximum practical cursor lifetime, remove the `Version == 1` parser in `R3`.

### Upgrading RPC Methods and Request Validation

- **Adding an RPC or Response Field:** Deploy Server `R1` implementing the RPC/field across 100% of Gateway pods first; deploy Web UI / CLI `R2` second, with explicit `Unimplemented` fallback in clients whenever host rollout pipelines are decoupled across repositories.
- **Adding a Required Request Field (Tightening Validation):**
  1. **Stage 1 (`R1` Server):** Accept the new field on the proto (`queue`), log/count a metric (`legacy_missing_queue_calls`) when callers omit it while still honoring the legacy fallback.
  2. **Stage 2 (`R2` Clients):** Upgrade all Web UI hosts, CLI tools, and SDK integrations to populate `queue`; verify `sum(rate(legacy_missing_queue_calls)) == 0`.
  3. **Stage 3 (`R3` Server):** Enforce `req.Queue != ""` with `InvalidArgument` and delete the legacy fallback.
