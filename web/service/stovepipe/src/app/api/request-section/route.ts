import { authenticationChallenge, isAuthorized, loadAuthConfiguration } from "../../../server/auth";
import { onLog, resolveHost } from "../../../server/host";

export const dynamic = "force-dynamic";

export async function GET(request: Request): Promise<Response> {
  if (!isAuthorized(request.headers.get("authorization"), loadAuthConfiguration())) return authenticationChallenge();
  const search = new URL(request.url).searchParams;
  const path = search.get("path");
  const section = search.get("section");
  if (!path || !section) return new Response(null, { status: 400 });
  const result = await resolveHost().readRequestSection({ path, search, signal: request.signal, onLog }, section);
  if (result.kind !== "section") return new Response(null, { status: result.kind === "forbidden" ? 403 : result.kind === "not-found" ? 404 : 400 });
  if (!result.result.ok) return new Response(null, { status: 503 });
  return Response.json(result.result.data, { headers: { "cache-control": "no-store" } });
}
