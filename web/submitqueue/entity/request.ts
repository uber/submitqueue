import type { WebError } from "./result.js";

/** One SubmitQueue request as shown in lists and detail pages. */
export interface RequestSummaryModel {
  /** Queue-scoped request ID; opaque, may contain `/`. */
  sqid: string;
  /** Queue the request was submitted to. */
  queue: string;
  /** Change URIs submitted together, in submission order. */
  changeUris: string[];
  /** Receipt time, Unix epoch milliseconds. */
  receivedAtMs: number;
  /** Time the current status was recorded, Unix epoch milliseconds, or `null` when the gateway does not report it. */
  updatedAtMs: number | null;
  /** Current lifecycle status; unknown values are kept verbatim. */
  status: string;
  /** Most recent failure message, or `null` when none was recorded. */
  lastError: string | null;
  /** Uninterpreted key/value metadata. */
  metadata: Record<string, string>;
}

/** Whether a history entry records a lifecycle status, an occurrence, or something unrecognized. */
export type HistoryEventType = "status" | "event" | "unknown";

/** One entry of a request's append-only history. */
export interface HistoryEventModel {
  /** Time the entry was recorded, Unix epoch milliseconds. */
  timestampMs: number;
  /** Entry kind. */
  type: HistoryEventType;
  /** Lifecycle status for `status` entries, otherwise `null`. */
  status: string | null;
  /** Occurrence name for `event` entries, otherwise `null`. */
  event: string | null;
  /** Failure message recorded with the entry, or `null`. */
  lastError: string | null;
  /** Uninterpreted key/value metadata. */
  metadata: Record<string, string>;
}

/** One page of requests received by a queue within a half-open window. */
export interface RequestListModel {
  /** Queue the requests belong to. */
  queue: string;
  /** Inclusive window start, Unix epoch milliseconds. */
  receivedAtOrAfterMs: number;
  /** Exclusive window end, Unix epoch milliseconds. */
  receivedBeforeMs: number;
  /** Requests on this page, newest received first. */
  requests: RequestSummaryModel[];
  /** Opaque cursor for the next page within the same window, or `null` on the last page. */
  nextPageToken: string | null;
}

/** One page of a queue's requests, newest received first. */
export interface QueueRequestsModel {
  /** Requests on this page, newest received first. */
  requests: RequestSummaryModel[];
  /** Opaque in-app URL of the next page; null on the final page. */
  nextHref: string | null;
}

/** A request with its retained history. */
export interface RequestDetailModel {
  /** The request's current summary. */
  request: RequestSummaryModel;
  /** History in recording order; empty when `historyError` is set. */
  history: HistoryEventModel[];
  /** Why history could not be loaded, or `null` when it loaded. */
  historyError: WebError | null;
  /** Optional verified dependency evidence; absence is unavailable, never an empty wait. */
  readonly dependencyObservation?: RequestDependenciesModel;
}

/** Structured explanation of a request's current failure. */
export interface RequestDiagnosisModel {
  /** Human-readable failure category. */
  title: string;
  /** Suggested next action, without classifying arbitrary error text. */
  guidance: string;
  /** Same-queue request recorded as the duplicate's original, if known. */
  duplicateOf: string | null;
  /** Reported conflicting paths; not necessarily exhaustive. */
  conflictingFiles: string[];
}

/** Evidence retained for one build attempt, not a live build status. */
export interface ObservedBuildAttemptModel {
  /** Stable grouping identity within the retained history. */
  key: string;
  /** Recorded batch identifier, or null. */
  batchID: string | null;
  /** Recorded speculation path identifier, or null. */
  pathID: string | null;
  /** Recorded build identifier, or null. */
  buildID: string | null;
  /** Recorded attempt identifier, or null. */
  attempt: string | null;
  /** Earliest retained observation time, Unix epoch milliseconds. */
  observedAtMs: number;
  /** Recorded terminal outcome, null when absent, or conflicting when retained outcomes disagree. */
  outcome: "passed" | "failed" | "cancelled" | "conflicting" | null;
  /** Absolute HTTP(S) build link without embedded credentials, or null. */
  buildURL: string | null;
}

/** One authorized, same-queue reference from an observed dependency batch. */
export interface RequestDependencyModel {
  /** Request identifier, displayed verbatim. */
  readonly sqid: string;
  /** Batch containing this request. */
  readonly batchId: string;
  /** Recorded batch lifecycle state, not the request's own status. */
  readonly batchState: "created" | "speculating" | "landing" | "cancelling";
}

/** Evidence with no identifiers when current freshness or visibility is unverified. */
export type RequestDependenciesModel =
  | {
    /** No current verified evidence or visible references. */
    readonly state: "unavailable" | "stale";
  }
  | {
    /** A completed observation that reports no dependency wait, not no other delay. */
    readonly state: "not_reported";
    /** Observation start, Unix epoch milliseconds. */
    readonly observedAtMs: number;
  }
  | {
    /** A passed path with verified unresolved dependencies. */
    readonly state: "waiting";
    /** Observation start, Unix epoch milliseconds. */
    readonly observedAtMs: number;
    /** Opaque identity of the tested path. */
    readonly pathId: string;
    /** Same-queue references visible to this viewer. */
    readonly dependencies: readonly RequestDependencyModel[];
  };
