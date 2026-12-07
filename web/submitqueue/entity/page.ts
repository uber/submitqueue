import type { LoadResult } from "./result.js";
import type { ChangeDetailModel } from "./change.js";
import type { QueueModel, QueueStatusModel } from "./queue.js";
import type { QueueRequestsModel, RequestDetailModel } from "./request.js";

/** How the client keeps a rendered page current. */
export interface WebRefreshModel {
  /** Whether the last page load left any requested data unavailable. */
  readFailed?: boolean;
  /** Whether a manual retry could recover the page; defaults to true. */
  manualRefreshAllowed?: boolean;
  /** Whether polling has stopped because the page can no longer change, or is too costly to poll. */
  terminal: boolean;
  /** Consecutive retryable failures behind this page; drives polling backoff. */
  transientFailureCount: number;
  /** Page a refresh moves to instead of reloading this one, or `null` to reload in place. */
  refreshHref: string | null;
}

/** Fields every serializable page model carries; `WebApp` relies on exactly these. */
export interface WebPageModel {
  /** Completion time of this page's read attempt, Unix epoch milliseconds; only successful reads renew data freshness. */
  readAtMs?: number;
  /** Identity of the rendered resource; changes whenever client state must reset. */
  key: string;
  /** Document title for the page, without any host-specific suffix. */
  title: string;
  /** Refresh policy for the page. */
  refresh: WebRefreshModel;
  /** GitHub review hosts explicitly permitted by this host; absent means no source-review links. */
  githubReviewHosts?: readonly string[];
}

/** Fields shared by every SubmitQueue page model. */
interface SubmitQueuePagePresentation extends WebPageModel {
  /** Path prefix of every in-app link; empty when mounted at the root. */
  basePath: string;
}

/** The queue directory. */
export interface QueueDirectoryPageModel extends SubmitQueuePagePresentation {
  /** Page discriminator. */
  kind: "queues";
  /** Configured queues, or why they could not be listed. */
  result: LoadResult<QueueModel[]>;
}

/** Requests one queue received, newest first. */
export interface QueueRequestsPageModel extends SubmitQueuePagePresentation {
  /** Page discriminator. */
  kind: "queue";
  /** Queue name. */
  queue: string;
  /** Statuses the list is restricted to, sorted; empty includes every status. */
  statuses: string[];
  /** Whether this page starts at a continuation rather than the newest request. */
  paged: boolean;
  /** In-app link to the newest requests under the same status filter. */
  latestHref: string;
  /** The first displayed page of requests, or why it could not be loaded. */
  result: LoadResult<QueueRequestsModel>;
  /** Queue pause observation, or `null` when this is a data-only load. */
  queueStatus: QueueStatusModel | null;
}

/** One request's summary or history. */
export interface RequestPageModel extends SubmitQueuePagePresentation {
  /** Page discriminator. */
  kind: "request";
  /** Selected tab. */
  view: "summary" | "history";
  /** The request and its history, or why it could not be loaded. */
  result: LoadResult<RequestDetailModel>;
  /** In-app link back to the request's queue. */
  backHref: string;
  /** In-app link to the summary tab. */
  summaryHref: string;
  /** In-app link to the history tab. */
  historyHref: string;
  /** In-app links for change URIs that have a change page, keyed by URI. */
  changeLinks: Record<string, string>;
  /** Display labels for change URIs, keyed by URI. */
  changeLabels: Record<string, string>;
  /** Queue pause observation for an active request; `null` for an unreadable or terminal request. */
  queueStatus: QueueStatusModel | null;
}

/** Submissions of one change. */
export interface ChangePageModel extends SubmitQueuePagePresentation {
  /** Page discriminator. */
  kind: "change";
  /** The change's submissions, or why they could not be loaded. */
  result: LoadResult<ChangeDetailModel>;
}

/** Any serializable SubmitQueue page. */
export type SubmitQueuePageModel =
  | QueueDirectoryPageModel
  | QueueRequestsPageModel
  | RequestPageModel
  | ChangePageModel;
