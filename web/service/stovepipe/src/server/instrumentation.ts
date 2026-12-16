import { SpanStatusCode, type Meter, type Tracer } from "@opentelemetry/api";
import type { createStovepipeWeb } from "@submitqueue/web-stovepipe/server";
import { LATENCY_BUCKETS_MS, observeTelemetry, withSpan } from "@submitqueue/web-service-shared/instrumentation";

export function instrumentStovepipeWeb(
  web: ReturnType<typeof createStovepipeWeb>,
  meter: Meter,
  tracer: Tracer,
): ReturnType<typeof createStovepipeWeb> {
  return {
    readRequestSection: web.readRequestSection,
    handle: request => withSpan(tracer, "stovepipe.web.page_load", async span => {
      const started = performance.now();
      let outcome: string = "exception";
      try {
        const result = await web.handle(request);
        outcome = result.kind;
        if (result.kind === "render") {
          let hasErrors: boolean;
          switch (result.model.kind) {
            case "queue":
              hasErrors = !result.model.requests.ok;
              break;
            case "issues":
              hasErrors = !result.model.issues.ok;
              break;
            case "projects":
              hasErrors = !result.model.projects.ok;
              break;
            case "broken-projects":
              hasErrors = !result.model.brokenProjects.ok;
              break;
            case "queue-project-history":
            case "project-history":
              hasErrors = !result.model.projectHistory.ok;
              break;
            case "queue-issue-history":
            case "issue-history":
              hasErrors = !result.model.issueHistory.ok;
              break;
            case "request":
              hasErrors = [
                result.model.history,
                result.model.projectStatus,
                result.model.requestIssues,
                result.model.fixAttempts,
                result.model.issueProjects?.result,
                result.model.projectIssues?.result,
              ].some((section) => section != null && !section.ok);
              break;
          }

          if (hasErrors) {
            outcome = "error";
            observeTelemetry(() => span?.setStatus({ code: SpanStatusCode.ERROR }));
          }
        }
        return result;
      } finally {
        observeTelemetry(() => span?.setAttribute("web.outcome", outcome));
        observeTelemetry(() => meter.createCounter("stovepipe.web.page_loads").add(1, { outcome }));
        observeTelemetry(() => meter.createHistogram("stovepipe.web.page_load_duration", {
          unit: "ms",
          advice: { explicitBucketBoundaries: LATENCY_BUCKETS_MS },
        }).record(Math.max(0, performance.now() - started), { outcome }));
      }
    }),
  };
}
