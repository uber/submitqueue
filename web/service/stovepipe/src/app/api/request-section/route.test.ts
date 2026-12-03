import { afterEach, beforeEach, expect, it, vi } from "vitest";
import { GET } from "./route";

const { readRequestSection } = vi.hoisted(() => ({ readRequestSection: vi.fn() }));
vi.mock("../../../server/host", () => ({ resolveHost: () => ({ readRequestSection }), onLog: vi.fn() }));
const authorization = `Basic ${Buffer.from("test:test").toString("base64")}`;
const search = new URLSearchParams({ path: "/repo%2Fmain/request/7", section: "project-issues", project: "project/one?x#y", projectIssues: "opaque+/=" });
function request(authorized = true) {
  return new Request(`http://localhost/api/request-section?${search}`, { headers: authorized ? { authorization } : {} });
}

beforeEach(() => {
  vi.stubEnv("STOVEPIPE_WEB_TOKEN", "test");
  readRequestSection.mockReset();
});
afterEach(() => vi.unstubAllEnvs());

it("authenticates before reading a section", async () => {
  expect((await GET(request(false))).status).toBe(401);
  expect(readRequestSection).not.toHaveBeenCalled();
});

it("returns just the authorized section with no caching and preserves opaque inputs", async () => {
  const data = { issues: [], complete: true, firstHref: null, nextHref: null };
  readRequestSection.mockResolvedValue({ kind: "section", result: { ok: true, data } });
  const response = await GET(request());
  expect(response.status).toBe(200);
  expect(response.headers.get("cache-control")).toBe("no-store");
  expect(await response.json()).toEqual(data);
  expect(readRequestSection).toHaveBeenCalledWith(expect.objectContaining({ path: "/repo%2Fmain/request/7", search, signal: expect.any(AbortSignal) }), "project-issues");
});

it.each([
  [{ kind: "invalid" }, 400],
  [{ kind: "forbidden" }, 403],
  [{ kind: "not-found" }, 404],
  [{ kind: "section", result: { ok: false, error: "unavailable" } }, 503],
])("maps a section failure %j to HTTP %s", async (result, status) => {
  readRequestSection.mockResolvedValue(result);
  expect((await GET(request())).status).toBe(status);
});
