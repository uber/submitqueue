import type { Int64Value } from "../../core/int64.js";

/**
 * Structural contract for the SubmitQueue gateway reads the web UI needs. A
 * Protobuf-ES / Connect client satisfies it directly; any other transport
 * (protobufjs, another RPC stack, a test fake) satisfies it through a thin adapter.
 * Requests use Protobuf-ES types (`bigint` for int64), so adapters convert
 * them; responses accept any common int64 representation.
 */

/** Per-call options; deadlines normally belong to the host's transport. */
export interface GatewayCallOptions {
  timeoutMs?: number;
}

export interface GatewayRequestSummary {
  sqid: string;
  queue: string;
  changeUris: readonly string[];
  receivedAtMs: Int64Value;
  /** Time the current status was recorded; zero from gateways that predate the field. */
  updatedAtMs: Int64Value;
  status: string;
  lastError: string;
  metadata: Readonly<Record<string, string>>;
}

export interface GatewayHistoryEvent {
  timestampMs: Int64Value;
  status: string;
  lastError: string;
  metadata: Readonly<Record<string, string>>;
  type: string;
  event: string;
}

export interface GatewayRequestDependencies {
  /** Queue scoping every identifier. */
  readonly queue: string;
  /** Request described by the observation. */
  readonly sqid: string;
  /** Request's observed batch, or empty when unverified. */
  readonly batchId: string;
  /** waiting, not_reported or unavailable; unknown values are unverified. */
  readonly state: string;
  /** Observation start, Unix epoch milliseconds, or zero when unverified. */
  readonly observedAtMs: Int64Value;
  /** Opaque tested-path identity, present only for waiting evidence. */
  readonly pathId: string;
  /** At most twenty same-queue references, absent when no wait is verified. */
  readonly dependencies: readonly {
    /** Request identifier, not an outbound URL. */
    readonly sqid: string;
    /** Batch containing the request. */
    readonly batchId: string;
    /** Recorded batch lifecycle state, not request status. */
    readonly batchState: string;
  }[];
}

export interface GatewayReader {
  /** Bounds are sent on a first page only; a `pageToken` carries its own window and statuses. */
  list(
    input: {
      queue: string;
      receivedLowerBound?: { case: "receivedAtOrAfterMs"; value: bigint };
      receivedUpperBound?: { case: "receivedBeforeMs"; value: bigint };
      pageSize: number;
      pageToken: string;
      /** Current statuses to include; absent includes every status. */
      statuses?: string[];
    },
    options?: GatewayCallOptions,
  ): Promise<{
    requests: readonly GatewayRequestSummary[];
    nextPageToken: string;
    receivedAtOrAfterMs: Int64Value;
    receivedBeforeMs: Int64Value;
  }>;
  getRequestSummaryByID(
    input: { sqid: string; queue: string },
    options?: GatewayCallOptions,
  ): Promise<{
    request?: GatewayRequestSummary | undefined;
  }>;
  getRequestHistoryByID(
    input: { sqid: string; queue: string },
    options?: GatewayCallOptions,
  ): Promise<{
    events: readonly GatewayHistoryEvent[];
  }>;
  /** Optional on older gateways; callers must verify each reference's visibility. */
  getRequestDependencies?(
    input: { sqid: string; queue: string },
    options?: GatewayCallOptions,
  ): Promise<GatewayRequestDependencies>;
}

export interface GatewayQueueReader {
  listQueues(
    input: Record<string, never>,
    options?: GatewayCallOptions,
  ): Promise<{ queues: readonly { name: string }[] }>;
}

/** Optional read supported by gateways that expose queue pause observations. */
export interface GatewayQueueStatusReader {
  getQueueStatus?(
    input: { queue: string },
    options?: GatewayCallOptions,
  ): Promise<{
    queue: string;
    rejectLands: boolean;
    freezeProcessing: boolean;
    observedAtMs: Int64Value;
    /** Optional pause message; absent from older gateways. */
    reason?: string;
  }>;
}

export interface GatewayChangeReader {
  getRequestSummaryByChangeURI(
    input: { queue: string; changeUri: string },
    options?: GatewayCallOptions,
  ): Promise<{ requests: readonly GatewayRequestSummary[] }>;
}

/** Server-side cancellation capability, separate from the read-only gateway contract. */
export interface GatewayCanceller {
  cancel(
    input: { queue: string; sqid: string; reason: string },
    options?: GatewayCallOptions,
  ): Promise<unknown>;
}

/** Every gateway read the SubmitQueue UI performs. */
export type SubmitQueueGateway = GatewayReader & GatewayQueueReader & GatewayChangeReader & GatewayQueueStatusReader;

/** Transport-neutral outcome of a failed gateway call. */
export type GatewayErrorCode = "invalid-argument" | "not-found" | "resource-exhausted" | "unavailable" | "unimplemented" | "internal";

/** Maps a rejected gateway call to a {@link GatewayErrorCode}; must not throw. */
export type GatewayErrorClassifier = (error: unknown) => GatewayErrorCode;
