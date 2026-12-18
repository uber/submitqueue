import type { FixAttemptsModel } from "../entity/index.js";
import type { StovepipeService } from "../extension/service/index.js";
import { parseRequestID } from "../core/route.js";
import { httpLink } from "./mapping.js";

export async function loadFixAttempts(
  service: StovepipeService, queue: string, requestId: string, pageToken: string, signal?: AbortSignal,
): Promise<FixAttemptsModel> {
  const result = await service.listFixAttemptsByRequestID(
    { queue, requestId: parseRequestID(requestId), pageSize: 50, pageToken }, signal ? { signal } : {},
  );
  return {
    attempts: result.fixAttempts.map(attempt => ({
      executorId: attempt.executorId,
      fixId: attempt.fixId,
      submittedAtMs: attempt.submission.value?.toString() ?? null,
      reportRecordedAtMs: attempt.reportRecording.value?.toString() ?? null,
      availableAtMs: attempt.availability.value?.toString() ?? null,
      changeHref: attempt.availability.case === undefined ? null : httpLink(attempt.changeUrl).href ?? null,
    })),
    nextPageToken: result.nextPageToken,
  };
}
