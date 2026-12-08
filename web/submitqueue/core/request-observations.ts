import type { HistoryEventModel, ObservedBuildAttemptModel, RequestDiagnosisModel, RequestSummaryModel } from "../entity/request.js";

const failureGuidance: Record<string, { title: string; guidance: string }> = {
  duplicate: { title: "Duplicate request", guidance: "Check the original request before submitting the same change again." },
  validation_rejected: { title: "Validation rejected", guidance: "Review the recorded error and fix the rejected requirement before submitting again." },
  build_failed: { title: "Build verification failed", guidance: "Inspect the recorded build output and resolve the failure before submitting again. Individual attempt outcomes may not have been retained." },
  merge_conflict: { title: "Merge conflict", guidance: "Rebase the changes onto the target branch, resolve the conflicts, and submit again." },
  land_failed: { title: "Could not land", guidance: "Review the recorded error and source review to find why the merge was refused." },
  internal_error: { title: "Processing error", guidance: "Contact the queue's operator with this request ID and the recorded error." },
};

export function requestDiagnosis(request: RequestSummaryModel): RequestDiagnosisModel | null {
  if (request.status !== "error") {
    return null;
  }
  const category = request.metadata.failure_category ?? "";
  const explanation = (Object.hasOwn(failureGuidance, category) ? failureGuidance[category] : null) ?? {
    title: "Unclassified error", guidance: "Review the recorded error and history. A specific cause or next step was not reported.",
  };
  return {
    ...explanation,
    duplicateOf: category === "duplicate" ? request.metadata.duplicate_of || null : null,
    conflictingFiles: category === "merge_conflict" ? (request.metadata.conflicting_files ?? "").split("\n").filter(Boolean) : [],
  };
}

function safeBuildURL(value: string | undefined): string | null {
  if (!value) {
    return null;
  }
  try {
    const url = new URL(value);
    return (url.protocol === "https:" || url.protocol === "http:") && !url.username && !url.password ? url.href : null;
  } catch {
    return null;
  }
}

export function observedBuildAttempts(history: readonly HistoryEventModel[]): ObservedBuildAttemptModel[] {
  const attempts = new Map<string, ObservedBuildAttemptModel>();
  for (const [index, item] of history.entries()) {
    if (item.type !== "event" || (item.event !== "building" && item.event !== "built" &&
      item.event !== "build_failed" && item.event !== "build_cancelled")) {
      continue;
    }
    const { batch_id: batchID, build_id: buildID, path_id: pathID, attempt } = item.metadata;
    const key = buildID ? JSON.stringify([batchID ?? "", "build", buildID]) :
      pathID && attempt ? JSON.stringify([batchID ?? "", "path", pathID, attempt]) : `unidentified-${index}`;
    const previous = attempts.get(key);
    const previousOutcome = previous?.outcome ?? null;
    const recordedOutcome = item.event === "built" ? "passed" :
      item.event === "build_failed" ? "failed" : item.event === "build_cancelled" ? "cancelled" : null;
    attempts.set(key, {
      key,
      batchID: batchID || previous?.batchID || null,
      pathID: pathID || previous?.pathID || null,
      buildID: buildID || previous?.buildID || null,
      attempt: attempt || previous?.attempt || null,
      observedAtMs: Math.min(item.timestampMs, previous?.observedAtMs ?? item.timestampMs),
      outcome: previousOutcome && recordedOutcome && previousOutcome !== recordedOutcome ? "conflicting" : previousOutcome ?? recordedOutcome,
      buildURL: previous?.buildURL ?? safeBuildURL(item.metadata.build_url),
    });
  }
  return [...attempts.values()].sort((a, b) => a.observedAtMs - b.observedAtMs);
}

export function recordedCancellation(history: readonly HistoryEventModel[]): HistoryEventModel | null {
  return history.filter(item => item.type === "status" && item.status === "cancelling")
    .reduce<HistoryEventModel | null>((latest, item) => latest === null || item.timestampMs >= latest.timestampMs ? item : latest, null);
}
