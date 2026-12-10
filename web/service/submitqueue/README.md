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

The OCI image is built by Bazel without a Dockerfile (`:image`, loaded as `submitqueue-web-service:latest` by `make web-image-load`), so local Compose, CI, and E2E run the same artifact. The Bazel production build uses Rspack through the experimental Next.js adapter. The local dev command uses Turbopack.

## Development against a running gateway

From the repository root, install the pinned workspace dependencies and build the packages used by the Next.js host.

```bash
pnpm --dir web --filter '@submitqueue/service-submitqueue-web...' install --frozen-lockfile
pnpm --dir web --filter '@submitqueue/service-submitqueue-web^...' --recursive run build
```

Set the URL to the gateway's published API port, then start the Next.js development server.

```bash
SUBMITQUEUE_GATEWAY_URL=http://127.0.0.1:8080 \
SUBMITQUEUE_GATEWAY_ALLOW_PLAINTEXT=true \
SUBMITQUEUE_WEB_TOKEN=test \
pnpm --dir web/service/submitqueue dev
```

Open the loopback URL Next.js prints and sign in as `test` with the password you set. Next.js watches the host sources. To edit the UI library at the same time, run `pnpm --dir web/submitqueue exec tsc -p tsconfig.build.json --watch` in another terminal.

For the full local Compose stack, run `make local-submitqueue-start`.

```bash
./tool/bazel test //web/service/submitqueue:all
```
