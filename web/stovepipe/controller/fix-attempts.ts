import type { FixAttemptsModel } from "../entity/index.js";
import type { StovepipeService } from "../extension/service/index.js";
import { httpLink } from "./mapping.js";

export async function loadFixAttempts(
  service: StovepipeService, queue: string, requestId: string, pageToken: string, signal?: AbortSignal,
): Promise<FixAttemptsModel> {
  const result = await service.listFixAttemptsByRequestID(
    { queue, requestId, pageSize: 50, pageToken }, signal ? { signal } : {},
  );
  return {
    attempts: result.fixAttempts.map(attempt => ({
      executorId: attempt.executorId,
      fixId: attempt.fixId,
      submittedAtMs: attempt.submittedAtMs?.toString() ?? null,
      reportRecordedAtMs: attempt.reportRecordedAtMs?.toString() ?? null,
      availableAtMs: attempt.availableAtMs?.toString() ?? null,
      changeHref: attempt.availableAtMs === undefined ? null : httpLink(attempt.changeUrl).href ?? null,
    })),
    nextPageToken: result.nextPageToken,
  };
}
