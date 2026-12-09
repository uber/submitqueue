import { requestCancellation } from "@submitqueue/web-submitqueue/server";
import { authenticationChallenge, isAuthorized, loadAuthConfiguration } from "../../../server/auth";
import { resolveReferenceGateway } from "../../../server/gateway";
import { resolveReferenceLogCallback } from "../../../server/observability";

export const dynamic = "force-dynamic";

const statusCodes = { requested: 202, "not-active": 409, invalid: 400, "not-found": 404, unavailable: 503, unconfirmed: 502 } as const;

/** All authenticated UI viewers may request cancellation; no identity is inferred from the shared credential. */
export async function POST(request: Request): Promise<Response> {
  if (!isAuthorized(request.headers.get("authorization"), loadAuthConfiguration())) return authenticationChallenge();
  // Next's request URL can name its bind address; Host is the browser-facing
  // authority. Never expand this boundary using X-Forwarded-Host.
  const authority = request.headers.get("host");
  if (!authority || request.headers.get("origin") !== `${new URL(request.url).protocol}//${authority}` ||
    (request.headers.has("sec-fetch-site") && request.headers.get("sec-fetch-site") !== "same-origin")) {
    return new Response(null, { status: 403 });
  }
  if (request.headers.get("content-type")?.split(";")[0]?.trim().toLowerCase() !== "application/json") {
    return new Response(null, { status: 415 });
  }
  // Queue and request IDs are small; bound bytes actually read, not a client-supplied Content-Length.
  const reader = request.body?.getReader();
  if (!reader) return new Response(null, { status: 400 });
  let body = "";
  let size = 0;
  let input: unknown;
  const decoder = new TextDecoder("utf-8", { fatal: true });
  try {
    for (;;) {
      const { value, done } = await reader.read();
      if (done) break;
      size += value.byteLength;
      if (size > 2048) {
        await reader.cancel();
        return new Response(null, { status: 413 });
      }
      body += decoder.decode(value, { stream: true });
    }
    body += decoder.decode();
    input = JSON.parse(body);
  } catch {
    return new Response(null, { status: 400 });
  } finally {
    reader.releaseLock();
  }
  if (input === null || typeof input !== "object" ||
    !("queue" in input) || typeof input.queue !== "string" ||
    !("sqid" in input) || typeof input.sqid !== "string" ||
    !("confirmed" in input) || input.confirmed !== true ||
    Object.keys(input).some(key => !["queue", "sqid", "confirmed"].includes(key))) {
    return new Response(null, { status: 400 });
  }
  const onLog = resolveReferenceLogCallback();
  const requestId = globalThis.crypto.randomUUID();
  const result = await requestCancellation(resolveReferenceGateway(), { queue: input.queue, sqid: input.sqid }, {
    onLog: (level, message, metadata) => onLog(level, message, { ...metadata, requestId }),
  });
  return Response.json(result, { status: statusCodes[result.kind], headers: { "cache-control": "no-store" } });
}
