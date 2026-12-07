# Web UI as a Mountable Module

## Decision

SubmitQueue publishes its browser UX as a mountable module: routing, data loading, page models, pages, layout, styling, navigation, and polling ship together, so a host renders the complete experience rather than rebuilding it. A deployer-owned host, in any React-capable server framework, supplies identity, gateway transport, cursor signing keys, logging, metrics, tracing, and its framework's navigation.

The module resembles `submitqueue/client/`, and each host resembles service wiring. The module consumes the published gateway contract structurally and maps it to presentation. Domain extensions stay behind the gateway.

Phase one is read-only: request summary, history, and queue receipt list ([status/list](submitqueue/status-list-api.md), [history](submitqueue/history-api.md)). Mutations require a separate authorization and audit design.

## Architecture

Deployers already run web platforms of their own, with their own server framework, React major version, RPC client, protobuf runtime, and identity and telemetry. A single configurable application, as cadence-web is, cannot run inside such a platform, and anything deeper than configuration means a fork. The UI therefore ships as a module that any React server host mounts. The module owns the user experience; the host owns infrastructure.

```
host        web/service/submitqueue   routes, framework adapter, wiring (the main.go counterpart)
  │ mounts
module      web/submitqueue           routing, controllers, pages, styles for SubmitQueue
```

How a page is served:

1. The host routes every path to one catch-all page and authenticates the viewer.
2. The host calls the module's single `handle` entry with the path. The module strips its mount path, parses the still-encoded rest into a route, applies the host's optional authorization, assigns a request ID, and opens a span and a duration metric.
3. The module loads the route through its controllers and the gateway client the host injected.
4. The module returns a redirect, a not-found or forbidden decision, or a serializable page model; expected outcomes are never exceptions.
5. The host renders the model with the module's client app. In the browser, the app routes links, refresh, and polling through the host's router.

The boundaries are enforced, not just documented. The module imports no generated protobuf code, protobuf runtime, transport, or web framework, and its client entry never reaches its controllers or Node APIs. Only the host chooses implementations, including its gateway transport and its framework adapter. A package test scans every file in the built tarball for forbidden imports, and Bazel visibility keeps web targets inside `web/` and the generated bindings inside the host and the end-to-end test.

## Responsibilities

| Module | Host |
|---|---|
| Routing in both directions, catalog validation, request and change lookup, receipt windows, pagination, internal links | One catch-all route that hands the still-encoded path to the host pipeline |
| Serializable page models with titles, complete BaseUI pages, shell, status and error states | Authentication, the principal it produces, optional per-route authorization, and BaseUI theme and Styletron providers |
| Client navigation, refresh, and polling policy, expressed through a navigation adapter | The adapter: the framework's link, push, and refresh; the host owns the page model and history |
| The gateway contract and default error classification | Gateway transport and credentials, logger, meter, tracer, configuration, and deployment |

Components render serializable props and never fetch; sessions, gateway clients, and protobuf messages stay on the server. A host that supplies no navigation adapter gets ordinary document navigation and manual refresh. The host loads the module's stylesheet for long-identifier wrapping, by importing it or by serving the file and linking to it. The module caches nothing unless the host configures a catalog cache keyed by viewer, and the host resolves the gateway per request when visibility depends on the viewer.

## URLs

The queue is the top-level navigation context. The directory lists the queues the gateway reports through `ListQueues`, including empty ones, rather than inferring queues from received requests.

| Page | Route | Example | Lookup |
|---|---|---|---|
| Queue directory | `/` | `/` | `ListQueues` |
| Queue and request list | `/<queue>` | `/demo-queue` | Rolling 24-hour receipt window |
| Request summary | `/<queue>/request/<request-id>` | `/demo-queue/request/10` | By request ID |
| Request history | `/<queue>/request/<request-id>?view=history` | `/demo-queue/request/10?view=history` | By request ID |
| GitHub change | `/<queue>/change/github/<host>/<org>/<repo>/pull/<pr>[/<sha>]` | `/demo-queue/change/github/github.com/uber/submitqueue/pull/123` | Exact URI when pinned; otherwise indexed review history |
| Phabricator change | `/<queue>/change/phab/<host>/D<revision>[/<diff>]` | `/demo-queue/change/phab/phabricator.example.com/D12345` | Exact URI when pinned; otherwise indexed review history |
| Git commit | `/<queue>/change/git/<host>/<repo>/<encoded-ref>/<sha>` | `/demo-queue/change/git/git.example.com/demo/refs%2Fheads%2Fmain/0123456789abcdef0123456789abcdef01234567` | Indexed history for the exact original Change URI |
| Batch detail | `/<queue>/batch/<batch-id>` | `/demo-queue/batch/4` | Deferred until a batch read contract exists |

Request IDs follow [queue-scoped resource IDs](submitqueue/workflow.md#resource-ids): the route supplies the queue and resource kind, and the ID passes to the gateway unchanged. IDs stay readable and opaque in the path, and a dot-only segment gets a visible `~` escape so browsers cannot normalize it away.

Change pages mirror the [change URI](change-uri.md): replace `<scheme>://` with `/<queue>/change/<scheme>/`, preserving authority and encoded path. GitHub pull requests and Phabricator revisions group submitted versions; a version segment pins their exact lookup. Commit-only Git requires a commit: its Review URI is the byte-exact original submitted Change URI, including query decorations. Different commits, decorations and escaped refs never group, even in legacy scans. Existing individual commit links work; ref-only Git links are intentionally unroutable. Git pages have no all-versions selector. A decorated Git commit carries its raw query inside the escaped final path segment, so a copied/reloaded route reconstructs the same URI without double-decoding its ref.

Review history reads one bounded queue-local index page and declares indexed-only coverage, even when empty; unindexed retained requests may be absent. Exact GitHub and Phabricator pins keep their existing lookup. Only an absent method or explicitly unimplemented endpoint permits the bounded receipt-window fallback; outages, forbidden reads and malformed responses remain errors. Both reads continue through an opaque `?page=` cursor.

Summary is the default request view, and `?view=history` makes History shareable. Queue URLs carry no timestamps: `/demo-queue` always shows the live window, and `/demo-queue?page=<cursor>` is a snapshot of an older page.

## Behavior

**Windows and pagination.** `List` takes a queue and a half-open receipt window. The module recalculates the trailing 24-hour window on refresh and keeps timestamps out of the URL. Older pages carry the gateway's continuation token verbatim as `?page=`; the token holds the original bounds, and the page shows the window the gateway echoes back. The module neither wraps nor signs the token, so hosts need no secret, and a token the gateway rejects redirects to the live first page. Browser reload retains an older page; its latest link or auto-refresh returns to the live first page.

**Time zones.** Timestamps default to the browser time zone. Clicking a dotted-underlined timestamp opens a shared popover with local and UTC values, ISO copying, and a Local/UTC display choice that applies to all timestamps and persists in local storage. Server rendering uses UTC until hydration resolves the browser zone and preference.

**Refresh and polling.** The header has an opt-in circular-arrow auto-refresh toggle, off by default. Its selected state stays visible while enabled, BaseUI tooltips identify Enable auto-refresh and Disable auto-refresh, and it animates only during a refresh. The interval remains ten seconds. Users reload the browser for manual updates. A refresh does not schedule the next until it has finished rendering. The wait is the poll interval plus jitter, grows across consecutive transport failures, and pauses while the document is hidden or the browser is offline. A request view stops once the summary is terminal and loaded history contains the same terminal status, or when a terminal summary pairs with a non-retryable history error that polling cannot fix. When enabled, a queue list keeps polling for the life of its window. Review history and Git commit pages refresh only on request, preserving the bounded legacy fallback policy; an exact GitHub or Phabricator pin, found by one exact lookup, keeps polling.

**Duration.** Queue rows and the request summary show the time from receipt to the terminal status. A request still in flight ticks once per second from one shared browser clock that pauses while the document is hidden, independent of auto-refresh, so a stale page keeps counting until it reloads. A finished request shows a fixed value, or a dash when its terminal time is not reported. Server rendering shows a dash for in-flight requests until hydration, avoiding a mismatch with the viewer's clock.

**Errors and values.** Gateway failures map from gRPC status: invalid argument and resource exhausted are user errors, not found is a missing resource, unavailable and deadline exceeded are transient, and everything else is internal. A transport with another error shape supplies its own classifier. Raw gateway messages are logged, never rendered, and views keep the last good data on transient failures. Status values stay strings with a display table and an unknown fallback. `int64` values arrive as bigint, number, string, or `Long` and become milliseconds after a safe-range check.

**Theme.** Views use BaseUI components with host-supplied `BaseProvider` and Styletron `Provider`. BaseUI owns layout, responsive grids, colors and typography; the stylesheet only enables wrapping long identifiers. There is no independent library theme or styling engine. Hosts choose light, dark, custom, or system-driven themes and own SSR extraction and client hydration. The reference Next.js hosts share a request-scoped Styletron registry that streams new styles and hydrates them in the browser. BaseUI and Styletron React are peers alongside React and React DOM; React 18 and 19 are both supported.

**Appearance.** The shared header control follows the system until the viewer toggles it, then remembers an explicit light or dark choice in a site-wide cookie. Its preference provider supplies state only and does not install a BaseUI theme, styling provider, or document styles. Hosts opt in and map the selected and resolved modes to their own themes; without that provider the control is hidden. The reference hosts choose BaseUI's light and dark themes and use an optional shared theme helper with native system-responsive colors so the first paint matches the system before JavaScript loads.

**Packaging.** Hosts process the ESM UI entries with their bundler for SSR and the browser. BaseUI imports use package entry points, such as `baseui/block`, so the host can supply its own BaseUI package layout. The separate `/server` entries run directly in Node and do not load BaseUI. Package consumer tests exercise direct Node page loading and UI rendering and hydration through Vite.

## Observability and identity

Metrics and tracing use injected OpenTelemetry meters and tracers, defaulting to the API's no-op providers. Logging uses a synchronous `onLog` callback passed with each page request: severity, message, and structured metadata, including the request ID and the original error under `error`. The host binds the callback to its request-scoped logger; the libraries have no logging-library dependency. Omitting the callback is silent, and callback exceptions cannot change page outcomes. Every gateway read and page load is timed and traced. The reference hosts write Pino JSON logs, serializing errors under `err`, and SubmitQueue exposes Prometheus metrics only when a port is configured. The reference host registers no tracer provider, so its spans are no-ops; a host that registers OpenTelemetry tracing can also add a gateway interceptor that propagates trace context.

Identity has no shared library to depend on, so the host authenticates and passes an opaque principal. The module never sees credentials.

## Generated bindings

The repository publishes `.proto` sources. The module depends only on the structural shape of a gateway client, so a Protobuf-ES and Connect client satisfies it directly and any other client satisfies it through a thin adapter; a deployer with its own toolchain vendors the protos and generates its own bindings. Inside the repository, private generated TypeScript serves the reference host's gateway client and the end-to-end test, with a drift test against the sources, the same way Go's bindings serve both its server and its tests.

## Layout

The workspace lives under `web/` and repeats the Go root layout; the UI is a gateway client rather than a Go service, so the domain uses the single-service shape. Bazel owns the Node toolchain, dependency graph, generated bindings, compilation, tests, Next.js production build, OCI image, and browser E2E; the pnpm workspace exists for editors, and Gazelle excludes `web/`.

| Go | Web | Holds |
|---|---|---|
| `{domain}/entity`, `core`, `extension`, `controller` | `web/submitqueue/` | View models and load results, paths and routing, observability helpers, the gateway and cursor contracts with their fakes and HMAC codec, per-page controllers, plus `view/` for the app, pages, building blocks, and the stylesheet |
| `api/{domain}/{service}` | `web/api/` | Private generated bindings for the host and the E2E test |
| `service/{domain}/{service}` | `web/service/submitqueue/` | The reference host: `src/server` (wiring, free of Next.js), `src/next` (the Next.js adapter), `src/app` (routes) |

## Acceptance

- Unit tests cover route round-trips, readable paths, timestamp conversion, stable list bounds, token-only continuation and rejected tokens, error classification and host classifiers, catalog caching, request-scoped logging, gateway and page metrics, mount paths and authorization, client navigation, and polling (transition-aware single flight, progressive backoff, hidden and offline pause, history-aware terminal stop).
- Every protected host layout and route repeats the authentication check rather than relying only on the Next.js proxy.
- `//web/test/e2e/submitqueue:web_test` runs the Bazel-built Go services, the Bazel-built web image, and a digest-pinned MySQL image with pulls and Dockerfile builds disabled. It covers the Basic-auth challenge, explicit h2c, newest-first lists, client-side navigation, a slash-containing request ID, lifecycle and build history, paginated change history, and axe checks.
- Built package tarballs are inspected for contents and forbidden imports, typechecked by a consumer written only against public entry points, rendered by a plain Node consumer through `handle`, and server-rendered and hydrated under React 18.

## Deferred

- Trusted change links and typed build-history links wait for a host-owned allowlist and a gateway field that distinguishes URLs from display metadata.
- TLS transport E2E, responsive screenshot matrices, focus and scroll restoration, and the full React and Next.js version matrix are follow-up coverage.

## Rejected

- **A single deployable application customized by configuration (cadence-web's model).** It cannot run inside a deployer's existing web platform, and customization beyond configuration means forking.
- **A shared platform package before a second module exists.** Splitting domain-free contracts and React building blocks into their own package adds a module registry, a second package boundary, and a stylesheet merge for a single consumer. They live in the module until another web module needs them.
- **Framework adapters in the module.** Each host owns its framework integration; the module stays framework-free, and the Next.js adapter lives with the reference host.
- **Logging, metrics, or authentication as module extensions.** Hosts already own those backends; the module accepts standard types instead, as the Go services accept zap and tally.
- **Client-side model fetching in the module.** Hosts' routers already own history and data loading, so the module asks the host to refresh or navigate instead of fetching page models itself.
- **An inline stylesheet for hosts that cannot import CSS.** Such hosts can serve the shipped file and link to it, which costs nothing extra.
- **A production application contract owned by this repository.** The host and OCI image are a local reference; a production deployer owns identity, telemetry, transport, and release policy.
- **Static export or embedding in a Go binary.** Request routes are dynamic, and the gateway stays private to a server that can authorize the caller.

## Appendix: reference UX

Design mockups with illustrative data. The implementation shows gateway change URIs rather than placeholder titles, and the mockups' slash-containing request IDs predate the scoped-ID contract above.

### Queue landing page

![Queue landing mockup showing a newest-first request table, status badges, displayed-page search, receipt window, and live refresh state.](image/web-ui/queue-landing.jpg)

Newest-first request table with displayed-page search, status, receipt times, and refresh controls.

### Request summary

![Request summary mockup showing an opaque request ID, current status, copy controls, Summary and History tabs, request facts, changes, and expandable metadata.](image/web-ui/request-summary.jpg)

Request identity and current status, with copy controls, changes, and expandable metadata.

### Request history

![Request history mockup showing timestamped lifecycle and build events, an event-type filter, and expanded build metadata.](image/web-ui/event-history.jpg)

Chronological lifecycle and build events with type filters, errors, and expandable metadata.

### Change submission history

![Change submission history mockup showing multiple SubmitQueue requests for GitHub PR 123 across two pinned versions, with receipt times, statuses, and a displayed-version filter.](image/web-ui/change-submission-history.jpg)

Submissions for a PR or revision, with version selection and separate status/history links for each request.
