# Stovepipe web UI

A framework-neutral React UI for queue requests, open issues, tracked and broken projects, issue history, queue-wide and per-project history, and request details. The host supplies authentication, backend transport, and routing adapters.

## Host integration

- Create the page loader with `createStovepipeWeb` from the `/server` entry, supplying queues and a `StovepipeService` client. Render page models with `StovepipeApp` from the UI entry; use `StovepipePaths` for a custom mount path.
- Import `@submitqueue/web-stovepipe/styles.css` and supply BaseUI and Styletron providers. The host owns the theme, SSR stylesheet extraction, and hydration.
- For client-side routing, use `WebNavigationProvider` and honor `WebLinkProps.scroll`.
- Supply `StovepipeViewProvider` with the live query string, same-page history updates, and an authenticated section loader so tabs and disclosures update without requesting the whole page. Direct links still render through the page loader.
- For incremental lists, supply authenticated continuation loaders. See the [reference host's provider setup](../service/stovepipe/src/next/view-provider.tsx).

See the [shared package contract](../README.md#layers) for bundling requirements and the [reference host](../service/stovepipe/README.md) for complete wiring and local startup. Shared [build and test commands](../README.md#build-test-run) apply to this package.

## Data semantics

- Missing results are unknown, not green. Recording completion does not imply validation success.
- Paginated listings are live, not snapshots.
- Broken projects show retained tracking state, which can lag validation. An empty page is not proof that the queue is healthy; continuation links remain available when more index entries exist.
- Issue history shows retained openings, repeat reports, and closures across requests, in newest-first request-acceptance order, preserving original event timestamps. Older coverage may be incomplete.
- Fix Attempts (`?view=fix-attempts`) lists retained milestones per executor and fix, with an independent `fixes` continuation. A received tracking report does not establish that work started. A verified change can be pre-existing and does not establish merge or recovery. Older fix history was not backfilled.
