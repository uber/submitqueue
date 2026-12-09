/** Queue-scoped target of a cancellation request. Identifiers are passed through unchanged. */
export interface RequestCancellationInput {
  /** Queue containing the request. */
  queue: string;
  /** Opaque request ID within the queue. */
  sqid: string;
}

/** Acceptance of intent is not a terminal cancellation outcome. */
export type RequestCancellationResult =
  | { kind: "requested" }
  | { kind: "not-active" }
  | { kind: "invalid" }
  | { kind: "not-found" }
  | { kind: "unavailable" }
  | { kind: "unconfirmed" };

/** Host-protected mutation transport; absent means the UI is read-only. */
export type RequestCancellation = (input: RequestCancellationInput) => Promise<RequestCancellationResult>;
