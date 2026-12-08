import { afterEach, beforeEach, expect, it, vi } from "vitest";
import { POST } from "./route";
import * as route from "./route";

const { cancel, listQueues, getRequestSummaryByID } = vi.hoisted(() => ({
  cancel: vi.fn(), listQueues: vi.fn(), getRequestSummaryByID: vi.fn(),
}));
vi.mock("../../../server/gateway", () => ({
  resolveReferenceGateway: () => ({ cancel, listQueues, getRequestSummaryByID }),
}));
vi.mock("../../../server/observability", () => ({ resolveReferenceLogCallback: () => vi.fn() }));
const token = "local-fixture-token";
const authorization = `Basic ${Buffer.from(`test:${token}`).toString("base64")}`;
const input = { queue: "demo-queue", sqid: "123", confirmed: true };

function request(body: unknown = input, headers: Record<string, string> = {}) {
  return new Request("https://example.test/api/cancel", {
    method: "POST",
    headers: { authorization, host: "example.test", origin: "https://example.test", "content-type": "application/json", ...headers },
    body: typeof body === "string" ? body : JSON.stringify(body),
  });
}

beforeEach(() => {
  vi.stubEnv("SUBMITQUEUE_WEB_TOKEN", token);
  vi.clearAllMocks();
  listQueues.mockResolvedValue({ queues: [{ name: input.queue }] });
  getRequestSummaryByID.mockResolvedValue({ request: { queue: input.queue, sqid: input.sqid, status: "speculating" } });
  cancel.mockResolvedValue({});
});
afterEach(() => vi.unstubAllEnvs());

it("exports no GET mutation", () => {
  expect("GET" in route).toBe(false);
});

it("requires the same UI authentication again at execution time", async () => {
  const response = await POST(request(input, { authorization: "" }));
  expect(response.status).toBe(401);
  expect(response.headers.get("www-authenticate")).toContain("Basic");
  expect(listQueues).not.toHaveBeenCalled();
  expect(cancel).not.toHaveBeenCalled();
});

const forbiddenOrigins: Record<string, string>[] = [
  { origin: "" }, { origin: "null" }, { origin: "https://foreign.test" },
  { origin: "https://example.test.evil.test" }, { origin: "http://example.test" },
  { "sec-fetch-site": "cross-site" }, { "sec-fetch-site": "same-site" },
  { host: "" }, { origin: "https://foreign.test", "x-forwarded-host": "foreign.test" },
];
it.each(forbiddenOrigins)("rejects missing/foreign origin or cross-origin browser context %j before reading", async headers => {
  expect((await POST(request(input, headers))).status).toBe(403);
  expect(listQueues).not.toHaveBeenCalled();
  expect(cancel).not.toHaveBeenCalled();
});

it.each(["text/plain", "application/x-www-form-urlencoded", "multipart/form-data", ""])("rejects form/simple content type %s", async contentType => {
  expect((await POST(request(input, { "content-type": contentType }))).status).toBe(415);
  expect(cancel).not.toHaveBeenCalled();
});

it.each([{}, { ...input, confirmed: false }, { ...input, confirmed: undefined },
  { ...input, sqid: 123 }, { ...input, queue: null }, { ...input, actor: "not-trusted" },
  { ...input, reason: "unapproved public reason" }, null, "not JSON",
])("rejects malformed/unconfirmed/extra input %j", async body => {
  expect((await POST(request(body))).status).toBe(400);
  expect(cancel).not.toHaveBeenCalled();
});

it("bounds bytes actually received without trusting Content-Length", async () => {
  expect((await POST(request(" ".repeat(2049), { "content-length": "1" }))).status).toBe(413);
  expect(cancel).not.toHaveBeenCalled();
});

it("allows every authenticated UI viewer, passing only scoped IDs and an empty reason to the server gateway", async () => {
  const response = await POST(request(input, { "sec-fetch-site": "same-origin" }));
  expect(response.status).toBe(202);
  expect(response.headers.get("cache-control")).toBe("no-store");
  expect(await response.json()).toEqual({ kind: "requested" });
  expect(cancel).toHaveBeenCalledExactlyOnceWith({ queue: input.queue, sqid: input.sqid, reason: "" });
});

it("uses the browser-facing Host, not the Next bind address or forwarded host, for origin checks", async () => {
  const headers = { authorization, host: "example.test:4567", origin: "http://example.test:4567", "content-type": "application/json" };
  expect((await POST(new Request("http://0.0.0.0:3000/api/cancel", {
    method: "POST", headers, body: JSON.stringify(input),
  }))).status).toBe(202);
  cancel.mockClear();
  expect((await POST(new Request("http://0.0.0.0:3000/api/cancel", {
    method: "POST", headers: { ...headers, origin: "http://0.0.0.0:3000" }, body: JSON.stringify(input),
  }))).status).toBe(403);
  expect(cancel).not.toHaveBeenCalled();
});

it("rechecks queue/request scope and terminal races", async () => {
  expect((await POST(request({ ...input, queue: "other" }))).status).toBe(404);
  getRequestSummaryByID.mockResolvedValueOnce({ request: { ...input, queue: "other", status: "speculating" } });
  expect((await POST(request())).status).toBe(503);
  getRequestSummaryByID.mockResolvedValueOnce({ request: { ...input, status: "landed" } });
  expect((await POST(request())).status).toBe(409);
  expect(cancel).not.toHaveBeenCalled();
});

it("returns unconfirmed, not failed-to-send, when the gateway rejects after possible persistence", async () => {
  cancel.mockRejectedValue(new Error("private upstream details"));
  const response = await POST(request());
  expect(response.status).toBe(502);
  expect(await response.json()).toEqual({ kind: "unconfirmed" });
  expect(cancel).toHaveBeenCalledTimes(1);
});
