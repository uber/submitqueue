import { createLogCallback, type LogCallback } from "@submitqueue/web-platform/logging";
import { WebPaths } from "./core/paths.js";
import { parseRoute, type SubmitQueueWebRoute, type WebSearchParams } from "./core/route.js";
import { loadChangePage } from "./controller/change.js";
import { loadDirectoryPage, loadQueueDirectory } from "./controller/directory.js";
import type { GatewayLoadOptions } from "./controller/gateway-call.js";
import { notFound, type PageDependencies, type SubmitQueueWebResult } from "./controller/page.js";
import { loadQueuePage } from "./controller/queue.js";
import { loadRequestPage } from "./controller/request.js";
import type { LoadResult, QueueModel, QueueRequestsModel, WebError } from "./entity/index.js";
import type { GatewayErrorClassifier, SubmitQueueGateway } from "./extension/gateway/index.js";

export type { SubmitQueueWebResult } from "./controller/page.js";

/** Per-request values the host passes to every load. */
export interface SubmitQueueRequestContext {
  /** Identity the host authenticated; opaque to the module. */
  principal?: unknown;
  /** Correlation ID for logs and traces. */
  requestId?: string;
  /** Aborted when the viewer's request is abandoned. */
  signal?: AbortSignal;
  /** Logging callback scoped to this page load. */
  onLog?: LogCallback;
}

/** One page request, in framework-neutral terms. */
export interface SubmitQueueWebRequest {
  /** URL path from the host root, still percent-encoded, starting with `/`. */
  path: string;
  search: WebSearchParams;
  principal?: unknown;
  /** Correlation ID; generated when absent. */
  requestId?: string;
  signal?: AbortSignal;
  /** Host callback bound to this request's logging context; absent means silent. */
  onLog?: LogCallback;
}

/** Caches successful catalogs per key; the key must separate viewers whose gateway visibility differs. */
export interface QueueCatalogCache {
  ttlMs: number;
  key(context: SubmitQueueRequestContext): string;
}

export interface SubmitQueueWebOptions {
  /** The gateway, or a resolver called once per load; resolve per request when visibility depends on the viewer. */
  gateway: SubmitQueueGateway | ((context: SubmitQueueRequestContext) => SubmitQueueGateway);
  /** Builds links; its base path is where the host mounts the UI. */
  paths?: WebPaths;
  /** Trusted GitHub authorities whose source reviews may be linked; absent disables outbound review links. */
  githubReviewHosts?: readonly string[];
  /** Decides route visibility; dependency references require an explicit grant for each request. */
  authorize?(principal: unknown, route: SubmitQueueWebRoute): boolean | Promise<boolean>;
  /** Maps transport errors to codes; defaults to gRPC status codes (Connect, grpc-js). */
  classifyError?: GatewayErrorClassifier;
  /** Caches the queue catalog (`ListQueues`) across loads; absent means every load reads it. */
  queuesCache?: QueueCatalogCache;
  now?: () => number;
  newRequestId?: () => string;
}

/** One page of a queue's requests as data, such as a continuation an older-requests loader fetches. */
export interface SubmitQueueQueueRequestsRequest extends Omit<SubmitQueueWebRequest, "path"> {
  /** Queue name, decoded. */
  queue: string;
}

/** A page of a queue's requests, or why there is none; `invalid` covers a stale token or malformed filter. */
export type QueueRequestsResult =
  | { kind: "ok"; page: QueueRequestsModel }
  | { kind: "not-found" }
  | { kind: "forbidden" }
  | { kind: "invalid" }
  | { kind: "unavailable"; error: WebError };

export interface SubmitQueueWeb {
  /** Serves one page request; never throws for expected outcomes such as missing resources. */
  handle(request: SubmitQueueWebRequest): Promise<SubmitQueueWebResult>;
  /** Reads the same page of requests as the queue page for `search`, with the same authorization. */
  queueRequests(request: SubmitQueueQueueRequestsRequest): Promise<QueueRequestsResult>;
}

type QueueCatalogRead = { catalog: LoadResult<QueueModel[]>; readAtMs: number };
type QueueCatalogLoader = (gateway: SubmitQueueGateway, context: SubmitQueueRequestContext) => Promise<QueueCatalogRead>;

function cacheQueueCatalog(load: QueueCatalogLoader, cache: QueueCatalogCache, now: () => number): QueueCatalogLoader {
  const entries = new Map<string, { expiresAtMs: number; read: QueueCatalogRead }>();
  return async (gateway, context) => {
    const key = cache.key(context);
    const cached = entries.get(key);
    if (cached && cached.expiresAtMs > now()) {
      return cached.read;
    }
    const catalogRead = await load(gateway, context);
    const loadedAtMs = now();
    for (const [cachedKey, entry] of entries) {
      if (entry.expiresAtMs <= loadedAtMs) {
        entries.delete(cachedKey);
      }
    }
    if (catalogRead.catalog.ok) {
      entries.set(key, { expiresAtMs: loadedAtMs + cache.ttlMs, read: catalogRead });
    } else {
      entries.delete(key);
    }
    return catalogRead;
  };
}

function pathSegments(path: string): string[] {
  return path.split("/").filter((segment, index, all) => index > 0 && !(segment === "" && index === all.length - 1));
}

/**
 * Builds the SubmitQueue web UI. The host routes every page path to
 * `handle` and renders a `render` result with `SubmitQueueApp`. Nothing is
 * cached unless `queuesCache` is set.
 */
export function createSubmitQueueWeb(options: SubmitQueueWebOptions): SubmitQueueWeb {
  const paths = options.paths ?? new WebPaths();
  const mount = paths.basePath.split("/").filter(Boolean);
  const now = () => options.now?.() ?? Date.now();
  const newRequestId = options.newRequestId ?? (() => globalThis.crypto.randomUUID());
  const baseGatewayOptions: GatewayLoadOptions = {
    ...(options.classifyError ? { classifyError: options.classifyError } : {}),
  };
  const readQueues: QueueCatalogLoader = async (gateway, context) => {
    const catalog = await loadQueueDirectory(gateway, {
      ...baseGatewayOptions,
      ...(context.onLog ? { onLog: context.onLog } : {}),
    });
    return { catalog, readAtMs: now() };
  };
  const loadQueues = options.queuesCache ? cacheQueueCatalog(readQueues, options.queuesCache, now) : readQueues;

  async function load(route: SubmitQueueWebRoute, context: SubmitQueueRequestContext, includeQueueStatus: boolean): Promise<SubmitQueueWebResult> {
    const gateway = typeof options.gateway === "function" ? options.gateway(context) : options.gateway;
    const gatewayOptions = {
      ...baseGatewayOptions,
      ...(context.onLog ? { onLog: context.onLog } : {}),
    };
    const { catalog, readAtMs: catalogReadAtMs } = await loadQueues(gateway, context);
    const deps: PageDependencies = {
      gateway, paths, now, gatewayOptions, catalog, catalogReadAtMs,
      canReadRequest: (queue, sqid) => options.authorize?.(context.principal, { kind: "request", queue, sqid, search: {} }) ?? false,
    };
    if (route.kind === "queues") {
      return loadDirectoryPage(deps);
    }
    if (!route.queue || (catalog.ok && !catalog.data.some(queue => queue.name === route.queue))) {
      return notFound;
    }
    const search = route.search ?? {};
    switch (route.kind) {
      case "queue":
        return loadQueuePage(deps, route.queue, search, includeQueueStatus);
      case "request":
        return route.sqid ? loadRequestPage(deps, route.queue, route.sqid, search) : notFound;
      case "change":
        return loadChangePage(deps, route.queue, route.reference, search);
    }
  }

  async function serve(route: SubmitQueueWebRoute, request: SubmitQueueWebRequest, includeQueueStatus = true): Promise<SubmitQueueWebResult> {
    const requestId = request.requestId ?? newRequestId();
    const onLog = createLogCallback(request.onLog, { requestId, path: request.path });
    if (options.authorize && !(await options.authorize(request.principal, route))) {
      onLog("info", "Web page request was not authorized", {});
      return { kind: "forbidden" };
    }
    const context: SubmitQueueRequestContext = {
      requestId,
      onLog,
      ...(request.principal === undefined ? {} : { principal: request.principal }),
      ...(request.signal ? { signal: request.signal } : {}),
    };
    try {
      const result = await load(route, context, includeQueueStatus);
      return result.kind === "render" && options.githubReviewHosts !== undefined ?
        { ...result, model: { ...result.model, githubReviewHosts: [...options.githubReviewHosts] } } : result;
    } catch (cause) {
      onLog("error", "Web page load failed", { error: cause });
      throw cause;
    }
  }

  return {
    async handle(request) {
      const segments = pathSegments(request.path);
      if (!mount.every((segment, index) => segments[index] === segment)) {
        return notFound;
      }
      const route = parseRoute(segments.slice(mount.length), request.search);
      return route === null ? notFound : serve(route, request);
    },
    async queueRequests({ queue, ...request }) {
      if (queue === "") {
        return { kind: "not-found" };
      }
      const result = await serve({ kind: "queue", queue, search: request.search }, { ...request, path: paths.requests(queue) }, false);
      switch (result.kind) {
        case "render":
          if (result.model.kind !== "queue") {
            return { kind: "not-found" };
          }
          return result.model.result.ok ? { kind: "ok", page: result.model.result.data } : { kind: "unavailable", error: result.model.result.error };
        // The queue page redirects a stale token or a non-canonical filter; as data there is nothing to redirect to.
        case "redirect":
          return { kind: "invalid" };
        default:
          return result;
      }
    },
  };
}
