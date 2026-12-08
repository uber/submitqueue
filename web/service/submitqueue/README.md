# SubmitQueue web reference host

A local/demo Next.js host for the SubmitQueue module, and the composition root that chooses every implementation (like a Go service's `server/main.go`). Not a production authentication or deployment contract.

Every viewer accepted by the existing UI access gate may request cancellation. The authenticated `/api/cancel` JSON POST repeats that gate at execution time and rejects missing/foreign Origin, cross-origin Fetch Metadata, unconfirmed or oversized bodies, and non-JSON submissions before resolving the gateway. There is no GET mutation or cross-origin allowance. Cancellation uses the existing server-side gateway transport and host logs, never browser gateway credentials or inferred human identity. The confirmation covers possible whole-batch cancellation; the existing gateway and orchestrator remain authoritative for races and terminal outcomes. Fine-grained permissions are not implemented.

| Path | Holds |
|---|---|
| `src/server/` | Wiring, free of Next.js: environment config, demo Basic auth, the Connect gateway client and transport, pino, opt-in Prometheus, and `resolveReferenceWebHost` |
| `src/next/` | Everything Next.js-specific: catch-all page and metadata, the per-request auth check, navigation provider (`next/link` without prefetch, transition-aware refresh), queue-page loader for older requests, readiness route |
| `src/app/` | Routes: one optional catch-all page, `/healthz`, the authenticated uncached `/api/queue/<queue>/requests` JSON route, layouts, not-found and unauthorized pages |
| `src/proxy.ts` | Challenges anonymous browsers with HTTP Basic auth |

Two Next.js specifics: `next.config.ts` sets `htmlLimitedBots: /.*/` so page titles resolve before streaming, and Next leaves pino unbundled, so the image's runtime layer declares it.

| Variable | Meaning |
|---|---|
| `SUBMITQUEUE_GATEWAY_URL` | Gateway URL (TLS unless plaintext is allowed) |
| `SUBMITQUEUE_GATEWAY_ALLOW_PLAINTEXT` | `true` to allow local h2c |
| `SUBMITQUEUE_WEB_TOKEN` | Basic-auth password for user `test` (demo default `test`) |
| `SUBMITQUEUE_WEB_METRICS_PORT` | Optional Prometheus port |
| `LOG_LEVEL` | pino level, default `info` |

The OCI image is built by Bazel without a Dockerfile (`:image`, loaded as `submitqueue-web-service:latest` by `make web-image-load`), so local Compose, CI, and E2E run the same artifact.

```bash
./tool/bazel test //web/service/submitqueue:all
make local-submitqueue-start
```
