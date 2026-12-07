/** One queue configured in the gateway. */
export interface QueueModel {
  /** Unique queue name. */
  name: string;
  /** Optional description; empty when the gateway provides none. */
  description: string;
}

/** A successful pause observation, unsupported read, or failed read; neither missing state implies running. */
export type QueueStatusModel =
  | {
    /** Successful observation of both independent switches. */
    kind: "observed";
    /** Queue whose switches were observed. */
    queue: string;
    /** Whether new submissions are refused. */
    rejectLands: boolean;
    /** Whether further queue processing is held. */
    freezeProcessing: boolean;
    /** Successful gateway read time, Unix milliseconds, not when an operator changed the switches. */
    observedAtMs: number;
    /** Operator-supplied Markdown message, empty when not provided. */
    reason: string;
  }
  | {
    /** Whether the read is unsupported or could not be completed. */
    kind: "unsupported" | "unavailable";
    /** Queue whose status could not be read. */
    queue: string;
  };
